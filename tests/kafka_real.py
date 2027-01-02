"""Un Kafka de verdad, de usar y tirar, para contrastar con él el del simulador. Se arranca con el Java de Spark, en un puerto libre.

Cada ejercicio estrena servidor: es lo que pasa en la web, y en Windows un servidor se cae si se le borra un tema.
"""
import atexit, contextlib, os, pathlib, re, shutil, socket, subprocess, tempfile, time
DE_SERIE, vivo, ocupados, clientes = "localhost:9092", None, [], []


def _libres():
    ss = [socket.socket() for _ in range(2)]
    for s in ss: s.bind(("127.0.0.1", 0))
    ps = [s.getsockname()[1] for s in ss]
    for s in ss: s.close()
    return ps


def arranca():
    """Cierra el que hubiera y deja otro en marcha, sin temas. Devuelve el puerto."""
    global vivo
    cierra()
    casa, java = pathlib.Path(os.environ["KAFKA_HOME"]), os.path.join(os.environ["JAVA_HOME"], "bin", "java") if os.environ.get("JAVA_HOME") else "java"
    p, c = _libres(); d = tempfile.mkdtemp(prefix="kafka-").replace("\\", "/")
    seis = os.name == "nt"          # allí, kafka-python prueba primero con la dirección IPv6 de localhost
    pathlib.Path(d, "s.properties").write_text(f"""process.roles=broker,controller
node.id=1
controller.quorum.voters=1@127.0.0.1:{c}
listeners=PLAINTEXT://127.0.0.1:{p},{f'SEIS://[::1]:{p},' if seis else ''}CONTROLLER://127.0.0.1:{c}
advertised.listeners=PLAINTEXT://localhost:{p}{f',SEIS://localhost:{p}' if seis else ''}
inter.broker.listener.name=PLAINTEXT
controller.listener.names=CONTROLLER
listener.security.protocol.map=CONTROLLER:PLAINTEXT,PLAINTEXT:PLAINTEXT,SEIS:PLAINTEXT
log.dirs={d}/datos
num.partitions=1
offsets.topic.replication.factor=1
offsets.topic.num.partitions=1
transaction.state.log.replication.factor=1
transaction.state.log.min.isr=1
group.initial.rebalance.delay.ms=0
log.cleaner.enable=false
log.retention.ms=-1
""", encoding="utf-8")
    op = [java, "-Xmx512m", "-Dlog4j2.configurationFile=" + (casa / "config/tools-log4j2.yaml").resolve().as_uri(), "-cp", f"{casa}/libs/*"]
    subprocess.run([*op, "kafka.tools.StorageTool", "format", "-t", "MkU3OEVBNTcwNTJENDM2Qg", "-c", f"{d}/s.properties"], capture_output=True, check=True)
    with open(f"{d}/log.txt", "w") as log: q = subprocess.Popen([*op, "kafka.Kafka", f"{d}/s.properties"], stdout=log, stderr=log)
    vivo, fin = (q, d, p), time.time() + 60
    while True:
        with socket.socket() as s:
            if not s.connect_ex(("127.0.0.1", p)): return p
        if q.poll() is not None or time.time() > fin: raise RuntimeError("Kafka no arranca:\n" + pathlib.Path(d, "log.txt").read_text(errors="replace")[-2000:])
        time.sleep(.1)


def cierra():
    global vivo
    if vivo:
        despide(); vivo[0].kill(); vivo[0].wait(); shutil.rmtree(vivo[1], ignore_errors=True)
        reserva(vivo[2])
    vivo = None


def apunta():
    """Toma nota de cada cliente de kafka-python que se crea, y del hilo con el que habla, para poder cerrarlos."""
    from kafka import KafkaAdminClient, KafkaConsumer, KafkaProducer
    from kafka.net.selector import NetworkSelector
    for A in (KafkaAdminClient, KafkaConsumer, KafkaProducer, NetworkSelector):
        if hasattr(A, "sin_apuntar"): continue
        A.sin_apuntar = A.__init__
        def nace(self, *a, _de=A.__init__, **k): clientes.append(self); _de(self, *a, **k)
        A.__init__ = nace


def despide():
    """Cierra los clientes que el código dejó abiertos. Si no, su hilo sigue llamando a un servidor que ya no está, aunque el programa los haya olvidado, y su aviso se cuela en la lección siguiente."""
    como = {"KafkaProducer": {"timeout": 0}, "KafkaConsumer": {"autocommit": False, "timeout_ms": 0}}
    for c in clientes:
        if type(c).__name__ != "NetworkSelector":
            with contextlib.suppress(Exception): c.close(**como.get(type(c).__name__, {}))
    for c in clientes:
        if type(c).__name__ == "NetworkSelector":
            with contextlib.suppress(Exception): c.stop(5000)
    clientes.clear()


def reserva(p):
    """Los clientes de un Kafka cerrado siguen llamando a su puerto. Si Spark lo reutilizase, recibiría esas llamadas y protestaría: nadie más lo usa hasta acabar."""
    s = socket.socket()
    if os.name != "nt": s.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)          # allí, las conexiones recién cerradas lo ocupan un minuto
    try: s.bind(("127.0.0.1", p)); ocupados.append(s)
    except OSError: s.close()


def con_calma():
    """Kafka confirma un tema un instante antes de enseñarlo en la lista. Con el ordenador cargado se nota: aquí, crearlo espera siempre a que esté listo."""
    from kafka.admin import KafkaAdminClient as A
    if hasattr(A, "sin_calma"): return
    A.sin_calma = A.create_topics
    A.create_topics = lambda self, *a, **k: self.sin_calma(*a, **({} if k.get("validate_only") else {"wait_for_metadata": True}), **{c: v for c, v in k.items() if c != "wait_for_metadata"})


def con_puerto(codigo, el_mismo=False):
    """El código, con la dirección de un servidor recién puesto. Con `el_mismo`, vale el que ya esté en marcha."""
    apunta()
    if DE_SERIE not in codigo:
        if not el_mismo: despide()
        return codigo
    con_calma()
    return codigo.replace(DE_SERIE, f"localhost:{vivo[2] if el_mismo and vivo else arranca()}")


AVISOS = re.compile(r"^(<KafkaConnection|Connection failed: Kafka|Metadata refresh: failed|No node available for metadata refresh|Topic \S+ not found in cluster metadata).*\n?", re.M)          # los clientes de un servidor ya cerrado siguen protestando


def sin_puerto(texto):
    """Lo que ha salido, con la dirección de siempre y sin los avisos de conexión."""
    texto = AVISOS.sub("", texto)
    return re.sub(rf"localhost:{vivo[2]}\b", DE_SERIE, texto) if vivo else texto


atexit.register(cierra)
