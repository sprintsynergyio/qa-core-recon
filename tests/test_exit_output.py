"""The hook that keeps PySpark's Windows taskkill lines off stdout."""

import subprocess
import sys
import textwrap

PROGRAM = textwrap.dedent(
    """
    import atexit, subprocess, sys
    from qa_core_recon.spark import _silence_output_at_exit

    def noise():
        # Stands in for PySpark's taskkill, which writes to inherited stdout.
        subprocess.run([sys.executable, "-c", "print('SUCCESS: terminated')"])

    atexit.register(noise)
    atexit.register(_silence_output_at_exit)
    print("data ok")
    """
)


def test_exit_hook_drops_output_written_after_it():
    done = subprocess.run(
        [sys.executable, "-c", PROGRAM], capture_output=True, text=True, check=True
    )
    assert done.stdout.replace("\r\n", "\n") == "data ok\n"
    assert done.stderr == ""
