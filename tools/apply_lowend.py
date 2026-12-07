#!/usr/bin/env python3
"""Replay the lowend Telegram-removal programme onto a pristine upstream tree."""
import base64
import glob
import json
import lzma
import os
import re
import sys

src = sys.argv[1]
here = os.path.dirname(os.path.abspath(__file__))
parts = sorted(glob.glob(os.path.join(here, 'payload_*.txt')))
blob = ''.join(re.sub(r'\s+', '', open(p, encoding='ascii').read()) for p in parts)
prog = json.loads(lzma.decompress(base64.b64decode(blob)))

for path in prog['del']:
    fp = os.path.join(src, path)
    if os.path.exists(fp):
        os.remove(fp)

for path, ops in prog['mod'].items():
    fp = os.path.join(src, path)
    # A few paths are new files (the Room schema export), not rewrites.
    if not os.path.exists(fp):
        open(fp, 'w', encoding='utf-8').close()
    lines = open(fp, encoding='utf-8').read().splitlines(keepends=True)
    out, pos = [], 0
    for i1, i2, repl in ops:
        assert i1 >= pos, (path, i1, pos)
        out.extend(lines[pos:i1])
        out.append(repl)
        pos = i2
    out.extend(lines[pos:])
    open(fp, 'w', encoding='utf-8').write(''.join(out))

# drop directories that the removals left empty
for root, _dirs, _files in os.walk(src, topdown=False):
    if '.git' in root.split(os.sep) or os.path.abspath(root) == os.path.abspath(src):
        continue
    if not os.listdir(root):
        os.rmdir(root)

print('applied: %d files removed, %d files rewritten' % (len(prog['del']), len(prog['mod'])))
