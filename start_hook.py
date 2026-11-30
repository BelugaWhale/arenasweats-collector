"""Runs first in the packaged program, before PyInstaller's own start code (ArenaSweatsCollector.spec names it).

A collector up to 0.3.12 starts the new version of an update in a way that makes PyInstaller take it for a part of the
old one: it uses the files the old one unpacked, which have no window in them and are deleted as the old one ends. The
new version would end at once with an error box ("Tcl data directory ... not found"). So when the window's files are
not there, this starts the program once more, the way PyInstaller asks for (it then unpacks its own files), and ends
this copy. Later versions start the next one that way themselves (start_new_program in collector.py)."""

import os
import subprocess
import sys

if not os.path.isdir(os.path.join(sys._MEIPASS, "_tcl_data")) and "ARENASWEATS_STARTED_AGAIN" not in os.environ:
    subprocess.Popen([sys.executable] + sys.argv[1:], env=dict(
        os.environ, PYINSTALLER_RESET_ENVIRONMENT="1", ARENASWEATS_STARTED_AGAIN="1"))     # (once, not again and again)
    os._exit(0)
