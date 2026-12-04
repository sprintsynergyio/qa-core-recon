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


WRONG_ORDER = textwrap.dedent(
    """
    import atexit, subprocess, sys
    from qa_core_recon.spark import _silence_output_at_exit

    def noise():
        subprocess.run([sys.executable, "-c", "print('SUCCESS: terminated')"])

    # Silence registered first (as before getOrCreate) runs last, so taskkill
    # still prints. This is the order a regression must not ship.
    atexit.register(_silence_output_at_exit)
    atexit.register(noise)
    print("data ok")
    """
)


def test_silence_registered_first_does_not_hide_later_hooks():
    done = subprocess.run(
        [sys.executable, "-c", WRONG_ORDER], capture_output=True, text=True, check=True
    )
    assert "data ok" in done.stdout
    assert "SUCCESS: terminated" in done.stdout
