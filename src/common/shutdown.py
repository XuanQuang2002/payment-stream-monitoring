"""Stop a long-running service cleanly when Docker sends SIGTERM."""


def stop_on_sigterm(signum: int, frame: object) -> None:
    raise KeyboardInterrupt
