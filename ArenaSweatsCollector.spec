# How ArenaSweatsCollector.exe is built (PyInstaller 6.19.0, see .github/workflows/build.yml): a window, no console.
# Tk's files are trimmed of what the window never uses: Tcl's time zones and its translations of dates and times.
analysis = Analysis(["collector.py"], runtime_hooks=["start_hook.py"])     # (it runs before PyInstaller's own)
analysis.datas = [entry for entry in analysis.datas
                  if not entry[0].replace("\\", "/").startswith(("_tcl_data/tzdata/", "_tcl_data/msgs/"))]
EXE(PYZ(analysis.pure), analysis.scripts, analysis.binaries, analysis.datas, [], name="ArenaSweatsCollector",
    console=False, upx=False)
