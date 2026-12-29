"""Lo que Airflow espera de Linux y Windows no tiene. Solo para contrastar aquí."""
import os, sys, types, signal, warnings, concurrent.futures.thread, threading, random, logging, asyncio, multiprocessing, uuid
warnings.filterwarnings("ignore")
if os.name == "nt":
    os.register_at_fork = lambda **k: None
    import alembic.util.messaging, click
    def falso(n):
        m = types.ModuleType(n)
        def da(k):
            if k.startswith("__"): raise AttributeError(k)
            return 0 if k.isupper() or k.startswith(("LOCK", "RLIMIT", "F_")) else (lambda *a, **q: 0)
        m.__getattr__ = da; sys.modules[n] = m
    for n in ("fcntl", "resource", "pwd", "grp", "termios"):
        try: __import__(n)
        except Exception: falso(n)
    for s in ("SIGALRM","SIGKILL","SIGUSR1","SIGUSR2","SIGHUP","SIGQUIT","SIGCHLD","SIGTSTP","SIGCONT"):
        if not hasattr(signal, s): setattr(signal, s, signal.SIGTERM)
    signal.setitimer = lambda *a: None; signal.ITIMER_REAL = 0
    for n in ("getuid", "geteuid", "getgid", "getegid"):
        if not hasattr(os, n): setattr(os, n, lambda: 1000)
    os.set_inheritable = lambda *a: None
    threading.excepthook = lambda a: None          # el hilo que escucha a la tarea se queja al cerrar su conexión: no afecta
