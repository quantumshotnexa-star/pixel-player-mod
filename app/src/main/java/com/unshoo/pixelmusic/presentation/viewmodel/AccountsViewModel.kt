package com.unshoo.pixelmusic.presentation.viewmodel

import androidx.lifecycle.ViewModel
import androidx.lifecycle.viewModelScope
import com.unshoo.pixelmusic.data.gdrive.GDriveRepository
import com.unshoo.pixelmusic.data.repository.MusicRepository
import com.unshoo.pixelmusic.data.preferences.UserPreferencesRepository
import dagger.hilt.android.lifecycle.HiltViewModel
import javax.inject.Inject
import kotlinx.coroutines.flow.MutableStateFlow
import kotlinx.coroutines.flow.SharingStarted
import kotlinx.coroutines.flow.StateFlow
import kotlinx.coroutines.flow.combine
import kotlinx.coroutines.flow.distinctUntilChanged
import kotlinx.coroutines.flow.map
import kotlinx.coroutines.flow.onStart
import kotlinx.coroutines.flow.stateIn
import kotlinx.coroutines.flow.update
import kotlinx.coroutines.launch
import android.content.Context
import dagger.hilt.android.qualifiers.ApplicationContext

enum class ExternalServiceAccount {
    GOOGLE_DRIVE,
    YOUTUBE,
    LISTENBRAINZ
}

data class ExternalAccountUiModel(
    val service: ExternalServiceAccount,
    val title: String,
    val accountLabel: String,
    val syncedContentLabel: String,
    val isLoggingOut: Boolean,
    val isSyncEnabled: Boolean = true
)

data class AccountsUiState(
    val connectedAccounts: List<ExternalAccountUiModel> = emptyList(),
    val disconnectedServices: List<ExternalServiceAccount> = emptyList(),
    val userName: String? = null
)

@HiltViewModel
class AccountsViewModel @Inject constructor(
    private val musicRepository: MusicRepository,
    private val gDriveRepository: GDriveRepository,
    private val datastoreRepository: com.unshoo.pixelmusic.data.remote.youtube.DatastoreRepository,
    private val syncManager: com.unshoo.pixelmusic.data.worker.SyncManager,
    private val userPreferencesRepository: UserPreferencesRepository,
    @ApplicationContext private val context: Context
) : ViewModel() {

    val isSyncing = syncManager.isSyncing

    val syncEnabled: StateFlow<Boolean> = datastoreRepository.syncEnabled
        .stateIn(viewModelScope, SharingStarted.WhileSubscribed(5_000), true)

    fun syncLibrary() {
        viewModelScope.launch {
            syncManager.forceRefresh(syncCloud = true)
        }
    }

    val youtubeSyncPlaylistsAndLikes: StateFlow<Boolean> = userPreferencesRepository.youtubeSyncPlaylistsAndLikesFlow
        .stateIn(viewModelScope, SharingStarted.WhileSubscribed(5_000), true)

    val youtubeSyncListeningActivity: StateFlow<Boolean> = userPreferencesRepository.youtubeSyncListeningActivityFlow
        .stateIn(viewModelScope, SharingStarted.WhileSubscribed(5_000), true)

    val youtubePersonalizedExplore: StateFlow<Boolean> = userPreferencesRepository.youtubePersonalizedExploreFlow
        .stateIn(viewModelScope, SharingStarted.WhileSubscribed(5_000), true)

    val youtubePersonalizedQueue: StateFlow<Boolean> = userPreferencesRepository.youtubePersonalizedQueueFlow
        .stateIn(viewModelScope, SharingStarted.WhileSubscribed(5_000), true)

    fun toggleYoutubeSyncPlaylistsAndLikes(enabled: Boolean) {
        viewModelScope.launch {
            userPreferencesRepository.setYoutubeSyncPlaylistsAndLikes(enabled)
        }
    }

    fun toggleYoutubeSyncListeningActivity(enabled: Boolean) {
        viewModelScope.launch {
            userPreferencesRepository.setYoutubeSyncListeningActivity(enabled)
        }
    }

    fun toggleYoutubePersonalizedExplore(enabled: Boolean) {
        viewModelScope.launch {
            userPreferencesRepository.setYoutubePersonalizedExplore(enabled)
        }
    }

    fun toggleYoutubePersonalizedQueue(enabled: Boolean) {
        viewModelScope.launch {
            userPreferencesRepository.setYoutubePersonalizedQueue(enabled)
        }
    }

    private val loggingOutServices = MutableStateFlow<Set<ExternalServiceAccount>>(emptySet())

    private val gDriveStateFlow = combine(
        gDriveRepository.isLoggedInFlow,
        gDriveRepository.getFolders().map { it.size }
    ) { connected, folderCount ->
        connected to folderCount
    }

    private val youtubeStateFlow = combine(
        datastoreRepository.cookies.map { it.toRawCookie().isNotEmpty() }.distinctUntilChanged(),
        com.unshoo.pixelmusic.data.database.youtube.AppDatabase.getInstance(context).playlistRepository().observeAll().map { it.size }
    ) { connected, playlistCount ->
        connected to playlistCount
    }

    private val listenBrainzStateFlow = combine(
        userPreferencesRepository.listenBrainzTokenFlow,
        userPreferencesRepository.listenBrainzUsernameFlow,
        userPreferencesRepository.listenBrainzScrobblingEnabledFlow
    ) { session, username, enabled ->
        Triple(session.isNotEmpty(), username, enabled)
    }

    val uiState: StateFlow<AccountsUiState> = combine(
        combine(
            listOf(
                gDriveStateFlow,
                youtubeStateFlow,
                listenBrainzStateFlow
            )
        ) { it.toList() },
        loggingOutServices,
        datastoreRepository.ytUsername,
        datastoreRepository.syncEnabled
    ) { states, activeLogouts, ytName, ytSyncEnabled ->
        val (gDriveConnected, gDriveFolderCount) = (states.getOrNull(0) as? Pair<*, *>)?.let { (it.first as? Boolean ?: false) to (it.second as? Int ?: 0) } ?: (false to 0)
        val (youtubeConnected, youtubePlaylistCount) = (states.getOrNull(1) as? Pair<*, *>)?.let { (it.first as? Boolean ?: false) to (it.second as? Int ?: 0) } ?: (false to 0)
        val listenBrainzState = states.getOrNull(2) as? Triple<*, *, *>
        val listenBrainzConnected = listenBrainzState?.first as? Boolean ?: false
        val listenBrainzUsername = listenBrainzState?.second as? String ?: ""
        val listenBrainzScrobbleEnabled = listenBrainzState?.third as? Boolean ?: false

        val calculatedUserName = when {
            gDriveConnected && !gDriveRepository.userDisplayName.isNullOrBlank() -> gDriveRepository.userDisplayName
            youtubeConnected && ytName.isNotBlank() -> ytName
            else -> null
        }

        val connectedAccounts = buildList {
            if (gDriveConnected) {
                add(
                    ExternalAccountUiModel(
                        service = ExternalServiceAccount.GOOGLE_DRIVE,
                        title = "Google Drive",
                        accountLabel = gDriveRepository.userDisplayName
                            ?.takeIf { it.isNotBlank() }
                            ?: gDriveRepository.userEmail
                                ?.takeIf { it.isNotBlank() }
                            ?: "Google account connected",
                        syncedContentLabel = formatCount(
                            count = gDriveFolderCount,
                            singular = "synced folder",
                            plural = "synced folders"
                        ),
                        isLoggingOut = ExternalServiceAccount.GOOGLE_DRIVE in activeLogouts
                    )
                )
            }
            if (youtubeConnected) {
                add(
                    ExternalAccountUiModel(
                        service = ExternalServiceAccount.YOUTUBE,
                        title = "YouTube Client",
                        accountLabel = if (ytName.isNotBlank()) ytName else "YouTube session connected",
                        syncedContentLabel = if (ytSyncEnabled) formatCount(
                            count = youtubePlaylistCount,
                            singular = "synced playlist",
                            plural = "synced playlists"
                        ) else "Sync Paused",
                        isLoggingOut = ExternalServiceAccount.YOUTUBE in activeLogouts,
                        isSyncEnabled = ytSyncEnabled
                    )
                )
            }
            if (listenBrainzConnected) {
                add(
                    ExternalAccountUiModel(
                        service = ExternalServiceAccount.LISTENBRAINZ,
                        title = "ListenBrainz",
                        accountLabel = if (listenBrainzUsername.isNotBlank()) listenBrainzUsername else "ListenBrainz account linked",
                        syncedContentLabel = if (listenBrainzScrobbleEnabled) "Scrobbling enabled" else "Scrobbling disabled",
                        isLoggingOut = ExternalServiceAccount.LISTENBRAINZ in activeLogouts
                    )
                )
            }
        }

        val disconnectedServices = buildList {
            if (!gDriveConnected) add(ExternalServiceAccount.GOOGLE_DRIVE)
            if (!youtubeConnected) add(ExternalServiceAccount.YOUTUBE)
            if (!listenBrainzConnected) add(ExternalServiceAccount.LISTENBRAINZ)
        }

        AccountsUiState(
            connectedAccounts = connectedAccounts,
            disconnectedServices = disconnectedServices,
            userName = calculatedUserName
        )
    }.stateIn(viewModelScope, SharingStarted.WhileSubscribed(5_000), AccountsUiState())

    fun logout(service: ExternalServiceAccount) {
        if (service in loggingOutServices.value) return

        viewModelScope.launch {
            loggingOutServices.update { it + service }
            try {
                runCatching {
                    when (service) {
                        ExternalServiceAccount.GOOGLE_DRIVE -> gDriveRepository.logout()
                        ExternalServiceAccount.YOUTUBE -> {
                            datastoreRepository.saveYouTubeSession(com.unshoo.pixelmusic.data.model.youtube.Cookies(), "")
                            val cookieManager = android.webkit.CookieManager.getInstance()
                            cookieManager.removeAllCookies(null)
                            cookieManager.flush()
                            android.webkit.WebStorage.getInstance().deleteAllData()
                        }
                        ExternalServiceAccount.LISTENBRAINZ -> {
                            userPreferencesRepository.setListenBrainzAccount("", "")
                            com.unshoo.pixelmusic.data.listenbrainz.ListenBrainz.token = null
                            com.unshoo.pixelmusic.data.listenbrainz.ListenBrainz.username = null
                        }
                    }
                }
            } finally {
                loggingOutServices.update { it - service }
            }
        }
    }

    private fun formatCount(count: Int, singular: String, plural: String): String {
        return if (count == 1) {
            "1 $singular"
        } else {
            "$count $plural"
        }
    }
}
