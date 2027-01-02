"""Adds one claim file per pause to AIP's `resume`. Usage: claim.patch.py <sdk.py>"""
import sys
p = sys.argv[1]; s = open(p, encoding="utf-8").read()
old = '''        handle, path, bundle = self._reopen(run)
        engine = self._engine(Path(handle.workdir), handle.run.get("batch"), on_step, scripts=handle.scripts, handle=handle)
'''
assert s.count(old) == 1
new = '''        claim = self._reopen(run)[1].with_suffix(".resuming")
        try:
            os.close(os.open(claim, os.O_CREAT | os.O_EXCL | os.O_WRONLY))   # one process wins
        except FileExistsError:
            raise RunError({"error": "not_paused", "message": "another resume of this run has started and has not reported an end",
                            "resumable": False}, stopped=False) from None
        try:
            return self._resume_claimed(run, answers, agent, session, on_step, on_pause, work)
        finally:
            claim.unlink()                                                  # every normal end; a kill leaves it behind

    def _resume_claimed(self, run, answers, agent, session, on_step, on_pause, work):
''' + old          # the run file is read again here, after the claim
s = s.replace(old, new)
if "\nimport os\n" not in s: s = s.replace("\nimport ", "\nimport os\nimport ", 1)
open(p, "w", encoding="utf-8").write(s)
