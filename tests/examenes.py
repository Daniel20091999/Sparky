"""Prueba los exámenes, las preguntas de las lecciones, el paso de una etapa a otra, las medallas y el certificado, como lo haría una persona.

  examenes.py completo CARPETA            crea en CARPETA una copia del proyecto con un curso inventado de 8 etapas ya terminadas
  examenes.py nuevo|etapa2|salto|movil|todasmovil|final|finalmovil|preguntas|preguntasmovil|simulacro|simulacromovil|notas|notasmovil|niveles|nivelesmovil CAPTURAS

El examen final no se puede abrir en la web de verdad hasta que el curso esté entero: por eso se prueba con el curso inventado, que no se publica.
"""
from collections import Counter
import hashlib, json, os, pathlib, re, shutil, sys
import yaml
from firma import firmar, resultado
RAIZ = pathlib.Path(__file__).resolve().parent.parent
que, sal = sys.argv[1], pathlib.Path(sys.argv[2])
leer = lambda f: yaml.safe_load(f.read_text(encoding="utf-8"))


def completo():
    """40 bloques de 2 lecciones, copiadas de las que ya existen con otro identificador, y 8 exámenes de etapa."""
    shutil.rmtree(sal, ignore_errors=True); sal.mkdir(parents=True)
    for x in ("src", "engine", "index.html", "package.json", "tsconfig.json", "vite.config.ts"):
        (shutil.copytree if (RAIZ / x).is_dir() else shutil.copy)(RAIZ / x, sal / x)
    shutil.copytree(RAIZ / "public", sal / "public", ignore=shutil.ignore_patterns("audio"))
    shutil.copytree(RAIZ / "node_modules/pyodide", sal / "node_modules/pyodide")
    curso, origen = leer(RAIZ / "content/curso.yaml"), {}
    ejercicios = [e for f in sorted((RAIZ / "content/examenes").glob("etapa-[12].yaml")) for e in leer(f)["ejercicios"]]
    (sal / "content/examenes").mkdir(parents=True)
    for n, e in enumerate(curso["etapas"], 1):
        examen = []
        for b in e["bloques"]:
            k = b["id"]; de = f"b{(int(k[1:]) - 1) % 13 + 1:02}"
            b["lecciones"], b["previstas"] = ["l01", "l02"], []
            (sal / "content" / k).mkdir()
            for l in b["lecciones"]:
                (sal / "content" / k / f"{l}.yaml").write_text((RAIZ / "content" / de / f"{l}.yaml").read_text(encoding="utf-8").replace(f"{de}-", f"{k}-"), encoding="utf-8")
            examen += [{**x, "id": x["id"].replace(de, k), "repasa": f"{k}-l01"} for x in ejercicios if x["id"].startswith(f"examen-{de}-")]
        (sal / f"content/examenes/etapa-{n}.yaml").write_text(yaml.safe_dump({"ejercicios": examen}, allow_unicode=True, sort_keys=False), encoding="utf-8")
    (sal / "content/curso.yaml").write_text(yaml.safe_dump(curso, allow_unicode=True, sort_keys=False), encoding="utf-8")


if que == "completo": completo(); sys.exit()

from playwright.sync_api import sync_playwright
FINAL = que.startswith(("final", "niveles"))
CONT = (pathlib.Path(os.environ["COMPLETO"]) if FINAL else RAIZ) / "content"
URL = os.environ["COMPLETO_URL" if FINAL else "SPARKY_URL"]
CURSO = leer(CONT / "curso.yaml")["etapas"]
LEC = {l["id"]: l for f in CONT.glob("b*/l*.yaml") for l in [leer(f)]}
ETAPA = {b["id"]: n for n, e in enumerate(CURSO, 1) for b in e["bloques"]}
EJ = {e["id"]: e for f in (CONT / "examenes").glob("*.yaml") for e in leer(f)["ejercicios"]}
PREG = {f"{i}#{hashlib.sha1(q['p'].encode()).hexdigest()[:6]}": q for i, l in LEC.items() if "simulacro" not in l for q in l["quiz"] if q.get("examen") is not False}
CLAVE, HOY = "sparky:progreso", "2026-01-15"
liso = lambda t: re.sub(r"``(.+?)``(?!`)|`([^`]+)`", lambda m: m[1].strip() if m[1] else m[2], str(t))          # como se ve en pantalla
etapa = lambda i: ETAPA[re.search(r"b\d\d", i)[0]]


def hecho(*etapas, menos=()):
    """Progreso de alguien que ha completado esas etapas. Como los ficheros antiguos: sin `examenes`."""
    ls = [l for i, l in LEC.items() if etapa(i) in etapas]
    return {"version": 1, "nombre": "Prueba", "videos": {l["id"]: True for l in ls}, "quiz": {l["id"]: 1 for l in ls}, "borradores": {}, "dias": [HOY], "posicion": {},
            "ejercicios": {e["id"]: {"hecho": True, "fallos": 0, "pistas": 0} for l in ls for e in l["ejercicios"] if e["id"] not in menos}, "logros": {}}


def poner(d): pg.goto(URL); pg.evaluate("([k, d]) => { localStorage.clear(); if (d) localStorage.setItem(k, JSON.stringify(d)) }", [CLAVE, d]); pg.reload(); pg.wait_for_selector("h1")
def datos(): return json.loads(pg.evaluate("k => localStorage.getItem(k)", CLAVE))
def ir(r): pg.goto(f"{URL}#/{r}"); pg.wait_for_timeout(350)
def ve(t): pg.locator(f"main >> text={t}").first.wait_for(timeout=6000)
def no(t): assert not pg.locator("main", has_text=t).count(), f"no debería verse: {t}"
def foto(n):
    pg.wait_for_timeout(250); pg.screenshot(path=sal / f"examen-{que}-{n}.png", full_page=True)
    a = pg.evaluate("[document.documentElement.scrollWidth, innerWidth]"); assert a[0] <= a[1], (n, "se sale", a)
    rotas = pg.evaluate("[...document.images].filter(i => i.complete && !i.naturalWidth).map(i => i.src)"); assert not rotas, rotas


def empezar():
    b = pg.locator("button:text-matches('^(Hacer|Empezar|Repetir) el examen$')"); b.wait_for(); b.click()
    if pg.locator("text=Ya me lo sé").count(): pg.click("text=Ya me lo sé")
    pg.wait_for_selector(".en-curso")


def pegar(i, codigo):
    pg.locator(".cm-content").nth(i).click(); pg.keyboard.press("Control+a"); pg.keyboard.press("Delete")
    pg.evaluate("([t, i]) => { const d = new DataTransfer(); d.setData('text/plain', t); document.querySelectorAll('.cm-content')[i].dispatchEvent(new ClipboardEvent('paste', {clipboardData: d, bubbles: true, cancelable: true})) }", [codigo, i])


def contestar(id, mal=0, blanco=0, ejercicios=99, desde=0):
    """Responde bien, salvo las `mal` primeras; deja en blanco las `blanco` últimas y resuelve los `ejercicios` primeros."""
    x = datos()["examenes"][id]["intento"]; n = len(x["preguntas"])
    for k in range(desde, n - blanco):
        q = PREG[x["preguntas"][k]["id"]]; v = (q["c"] + (k < mal)) % len(q["o"])
        pg.locator("fieldset").nth(k).locator("button").nth(x["preguntas"][k]["orden"].index(v)).click()
    for k, e in enumerate(x["ejercicios"][:ejercicios]): pegar(k, EJ[e]["solucion"])
    return x


def entregar(nota, blancas=False):
    pg.click("text=Entregar el examen"); pg.click("text=Entregar igualmente" if blancas else "text=Sí, entregar")
    pg.wait_for_selector(".resultado", timeout=120000); assert pg.locator(".resultado strong").inner_text() == f"{nota} %", pg.locator(".resultado").inner_text()
    # Repaso: por número de lección, y con los fallos si hay más de uno
    (inf,) = [x["informe"] for x in datos()["examenes"].values() if x.get("informe", {}).get("nota") == nota][-1:]
    veces = Counter([q.split("#")[0] for q, _ in inf["fallos"]] + [EJ[e]["repasa"] for e in inf["malos"]])
    espera = [(i, f" {veces[i]} fallos" if veces[i] > 1 else "") for i in sorted(veces)]
    assert pg.evaluate("[...document.querySelectorAll('.repaso li')].map(x => [x.querySelector('a').hash.split('/')[2], x.querySelector('small')?.textContent ?? ''])") == [[*x] for x in espera], espera
    # El botón que sigue al resultado, separado de lo de arriba y de lo de abajo
    hueco = pg.evaluate("(() => { const r = document.querySelector('.resultado'), b = r.nextElementSibling?.querySelector('a.boton'); return b ? b.getBoundingClientRect().top - r.lastElementChild.getBoundingClientRect().bottom : 99 })()"); assert hueco >= 20, hueco


def numeros_alineados():
    """Los números de línea del editor van a la altura de su línea."""
    mal = pg.evaluate("""async () => { let r = 0; for (const e of document.querySelectorAll('.cm-editor')) { e.scrollIntoView(); await new Promise(f => setTimeout(f, 400));
      const g = e.querySelectorAll('.cm-lineNumbers .cm-gutterElement:not([style*=hidden])'), l = e.querySelectorAll('.cm-line'), i = Math.min(g.length, l.length) - 1;
      r = Math.max(r, Math.abs(g[i].getBoundingClientRect().top - l[i].getBoundingClientRect().top)) } return r }"""); assert mal < 3, mal


def comprobar_sorteo(x, id):
    qs, es = [q["id"] for q in x["preguntas"]], x["ejercicios"]
    assert (len({*qs}), len({*es})) == ((30, 4) if id == "final" else (15, 2)), x
    if id == "final":
        c = [sum(etapa(q) == k for q in qs) for k in range(1, 9)]; assert sorted(c) == [3, 3, 4, 4, 4, 4, 4, 4], c
        assert len({etapa(e) for e in es}) == 4, es
    else:
        assert all(etapa(q) == int(id) for q in [*qs, *es]); assert len({e[7:10] for e in es}) == 2, es
        assert len({q[:3] for q in qs}) == sum(v == int(id) for v in ETAPA.values()), qs


def nuevo():
    """Alguien nuevo: solo tiene abierta la etapa 1."""
    poner(None); pg.fill("#nombre", "Prueba"); pg.click("text=Entrar"); pg.wait_for_selector("text=Hola, Prueba")
    assert pg.locator(".llave").count() == 7 and pg.locator(".examen").count() == 9; foto("1-inicio")
    pg.locator(".bloque > summary").nth(5).click(); assert pg.locator(".bloque").nth(5).locator("li").count() > 5          # lo que trae se puede leer
    pg.locator(".bloque").nth(5).locator("li a").first.click(); ve("La etapa 2 está cerrada"); assert pg.locator("audio").count() == 0; foto("2-etapa-cerrada")
    pg.click("text=Ir al examen de la etapa 1"); ve("Examen de la etapa 1")
    ir("leccion/b07-l02/ejercicios"); ve("La etapa 2 está cerrada"); ir(f"ejercicios/{LEC['b07-l02']['ejercicios'][0]['id']}"); ve("La etapa 2 está cerrada"); assert not pg.locator(".practica").count()
    ir("etapa/3"); ve("te falta aprobar 2 exámenes"); ir("examen/2"); ve("La etapa 2 está cerrada")
    ir("examen/3"); ve("La etapa 3 está cerrada"); ir("ejercicios"); assert pg.locator(".candado").count(); foto("3-ejercicios")
    ir("examen/final"); ve("en preparación"); assert not pg.locator("button.boton").count(); ve("Exámenes de etapa"); foto("4-final")
    ir("certificado"); ve("cuando apruebes el examen final"); ir("logros"); foto("5-logros")
    assert pg.locator(".logros li").count() == 74 and pg.locator(".logros .medalla").count() == 9 and pg.locator("main h2").first.inner_text() == "Exámenes"
    assert pg.locator(".medalla.gris").count() == 1 and pg.locator(".medalla[src*=candado]").count() == 8

    # «Ya me lo sé»: avisa y deja elegir
    ir("examen/1"); ve("Lo que te falta de la etapa"); pg.click("text=Hacer el examen"); ve("Aún no has terminado esta etapa"); foto("6-aviso")
    pg.click("text=Repasar lo que me falta"); pg.wait_for_url("**#/leccion/b01-l01"); ir("examen/1"); empezar()
    x = datos()["examenes"]["1"]["intento"]; comprobar_sorteo(x, "1")
    for t in ("pista", "Ver la solución", re.compile("Correcto")): no(t)          # con mayúscula: una pregunta puede decir «el resultado correcto»

    # A medias: se cierra la página y sigue igual
    contestar("1", mal=9, blanco=3, ejercicios=1); antes = datos()["examenes"]["1"]["intento"]; assert len(antes["r"]) == 12
    a = pg.locator(".practica").first; a.locator("button:text-is('Ejecutar')").click(); a.locator(".salida").wait_for(timeout=60000)
    pg.wait_for_timeout(500); assert not a.locator(".aviso").count(), a.inner_text(); foto("7-a-medias")
    ir(""); ve("Tienes a medias el examen de la etapa 1"); pg.reload(); pg.click("text=Seguir con el examen"); pg.wait_for_selector(".en-curso")
    assert datos()["examenes"]["1"]["intento"] == antes and pg.locator(".opcion.elegida").count() == 12 and "Llevas 12 de 15 preguntas y 1 de 2 ejercicios" in pg.locator(".entrega").inner_text(); numeros_alineados()

    # Suspenso: 3 bien de 15 y 1 ejercicio de 2: 12 + 20
    pg.click("text=Entregar el examen"); ve("Te quedan 3 preguntas sin responder y 1 ejercicio sin tocar"); foto("8-entregar"); pg.click("text=Seguir con el examen"); entregar(32, True)
    ve("Esta vez no ha salido"); pg.click("text=Ver lo que has fallado"); assert pg.locator(".fallos li").count() == 13
    for q in x["preguntas"][:9]:
        assert liso(PREG[q["id"]]["o"][PREG[q["id"]]["c"]]) not in pg.locator(".fallos").inner_text().split("\n"), "enseña la respuesta buena"
    foto("9-suspenso"); d = datos(); assert not d["logros"].get("examen-1") and "intento" not in d["examenes"]["1"]
    ir("leccion/b06-l01"); ve("La etapa 2 está cerrada"); ir("examen/1"); pg.locator(".repaso a").first.click(); pg.wait_for_url("**/teoria")

    # Lo repite: otras preguntas y otros ejercicios. Aprueba con lo justo: 12 de 15 y 1 de 2 son un 68, y 13 de 15, un 72.
    ir("examen/1"); empezar(); y = contestar("1", mal=3, ejercicios=1); comprobar_sorteo(y, "1")
    ids = lambda i: {q["id"] for q in i["preguntas"]} | {*i["ejercicios"]}
    assert not ids(x) & ids(y), "repite preguntas"
    entregar(68, True); empezar(); contestar("1", mal=2, ejercicios=1); entregar(72, True); ve("Aprobado. ¡Enhorabuena!"); foto("10-aprobado")
    d = datos(); assert d["logros"]["examen-1"] and d["examenes"]["1"]["aprobado"]
    # Matrícula, y después una nota peor, que no la quita
    empezar(); contestar("1"); entregar(100); ve("Matrícula. ¡Enhorabuena!"); foto("11-matricula")
    empezar(); pg.click("text=Entregar el examen"); pg.click("text=Entregar igualmente"); pg.wait_for_selector(".resultado"); assert pg.locator(".resultado strong").inner_text() == "0 %"
    assert datos()["examenes"]["1"]["mejor"] == 100; ir("logros"); assert pg.locator(".logros .medalla[src*=matricula]").count() == 1; foto("12-logros")
    ir("leccion/b06-l01"); pg.wait_for_selector("audio", state="attached"); ir("examen/2"); ve("Cómo es")


def etapa2():
    """Alguien que ya iba por la etapa 2 antes de que hubiera exámenes."""
    viejo = hecho(1); viejo["videos"]["b07-l03"] = True; viejo["borradores"] = {"b07-l03-e1": "mi código"}
    viejo["logros"] = {k: HOY for k in ("bienvenida", "video1", "ej1", "leccion1", "etapa-1", *(f"bloque-b0{i}" for i in range(1, 6)))}
    poner(viejo); assert pg.locator(".llave").count() == 6; foto("1-inicio")
    ir("leccion/b06-l01"); pg.wait_for_selector("audio", state="attached"); ir("leccion/b13-l01"); pg.wait_for_selector("audio", state="attached")
    ir("leccion/b05-l07/ejercicios"); pg.locator("main a", has_text="Ir al examen de la etapa 1").wait_for()          # la última lección de la etapa lleva a su examen
    ir("examen/1"); ve("Empezar el examen"); foto("2-examen"); ir("examen/2"); pg.click("text=Hacer el examen"); ve("Aún no has terminado"); ir("leccion/b14-l01"); ve("La etapa 3 está cerrada"); ve("te falta aprobar un examen")
    ir("leccion/b06-l01/preguntas")
    for i, q in enumerate(LEC["b06-l01"]["quiz"]): pg.locator("fieldset").nth(i).locator("button").nth(q["c"]).click()
    d = datos()
    for k in ("videos", "quiz", "ejercicios", "borradores", "logros"): assert viejo[k].items() <= d[k].items(), f"se pierde algo de {k}"
    ir("logros"); si = pg.locator(".logros li.si").count(); assert si >= len(viejo["logros"]), si
    # Python no arranca: el examen no se pierde ni se suspende
    ir("examen/1"); empezar(); contestar("1"); antes = datos()["examenes"]["1"]
    pg.route("**/pyodide/**", lambda r: r.abort()); pg.reload(); pg.wait_for_selector(".en-curso"); pg.click("text=Entregar el examen"); pg.click("text=Sí, entregar")
    pg.wait_for_selector("text=Tu examen sigue guardado", timeout=90000); assert datos()["examenes"]["1"] == antes; foto("3-sin-python"); pg.unroute_all(); pg.reload(); pg.wait_for_selector(".en-curso"); err.clear(); entregar(100)
    # Copia de seguridad: ida y vuelta con exámenes
    copia = datos(); ir("perfil"); f = sal / "copia.json"; f.write_text(json.dumps(copia), encoding="utf-8"); poner(None); pg.fill("#nombre", "Otra"); pg.click("text=Entrar"); pg.wait_for_selector("text=Hola, Otra"); ir("perfil")
    pg.on("dialog", lambda x: x.accept()); pg.locator("input[type=file]").set_input_files(f); pg.wait_for_timeout(500); assert datos()["examenes"] == copia["examenes"] and datos()["respuestas"] == copia["respuestas"] and copia["respuestas"]["b06-l01"]
    # Datos estropeados o preguntas que ya no existen: ni se rompe ni borra lo demás
    d = json.loads(json.dumps(copia)); d["examenes"] = {"1": {"mejor": "x"}, "2": {"mejor": 20, "vistas": [], "intento": {"preguntas": [{"id": "b06-l01#nada", "orden": [0, 1]}], "r": {}, "ejercicios": ["examen-b06-a"], "codigo": {"examen-b06-a": "mío = 1"}}}}
    poner(d); ir("examen/2"); pg.wait_for_selector(".en-curso"); pg.wait_for_timeout(300); x = datos()["examenes"]["2"]["intento"]; assert len(x["preguntas"]) == 15 and len(x["ejercicios"]) == 2 and x["codigo"] == {"examen-b06-a": "mío = 1"}, x


def salto():
    """Alguien que ya sabe y se salta las etapas 1 a 7 con el examen."""
    poner({**hecho(), "logros": {}}); ir("examen/1"); empezar(); contestar("1", mal=1, ejercicios=2); entregar(96)
    pg.wait_for_selector(".avisos .medalla"); foto("1-matricula"); pg.locator("main a.boton", has_text="Ir a la etapa 2").click(); pg.wait_for_selector("audio", state="attached")
    d = datos(); assert "etapa-1" not in d["logros"] and "examen-1" in d["logros"] and not d["ejercicios"], d["logros"]
    ir(""); ve("Te toca la lección 39"); ve("Empezar la lección"); assert pg.locator(".llave").count() == 6; foto("2-inicio")
    ir("examen/2"); empezar(); x = contestar("2", mal=4); comprobar_sorteo(x, "2"); entregar(84); ir("leccion/b14-l01"); pg.wait_for_selector("audio", state="attached")
    ir(""); assert pg.locator(".llave").count() == 5
    # Las etapas 3 a 7, con sus ejercicios de Delta, de RDD, de planes, de pandas, de Airflow, de flujos y de grafos. La 8 aún no tiene examen
    ir("examen/4"); ve("La etapa 4 está cerrada"); ir("examen/3"); empezar(); x = contestar("3", mal=2); comprobar_sorteo(x, "3"); entregar(92); foto("3-etapa-3")
    ir(""); assert pg.locator(".llave").count() == 4; ir("leccion/b19-l01"); pg.wait_for_selector("audio", state="attached")
    ir("examen/5"); ve("La etapa 5 está cerrada"); ir("examen/4"); empezar(); x = contestar("4", mal=2); comprobar_sorteo(x, "4"); entregar(92); foto("4-etapa-4")
    ir(""); assert pg.locator(".llave").count() == 3; ir("leccion/b23-l01"); pg.wait_for_selector("audio", state="attached")
    ir("examen/6"); ve("La etapa 6 está cerrada"); ir("examen/5"); empezar(); x = contestar("5", mal=2); comprobar_sorteo(x, "5"); entregar(92); foto("5-etapa-5"); ir("perfil"); nivel("Intermedio", ["6", "7", "8", "final"]); foto("5-nivel")
    ir(""); assert pg.locator(".llave").count() == 2; ir("leccion/b27-l01"); pg.wait_for_selector("audio", state="attached")
    ir("examen/7"); ve("La etapa 7 está cerrada"); ir("examen/6"); empezar(); x = contestar("6", mal=2); comprobar_sorteo(x, "6"); entregar(92); foto("6-etapa-6"); ir("perfil"); nivel("Intermedio", ["7", "8", "final"]); foto("6-nivel")
    ir(""); assert pg.locator(".llave").count() == 1; ir("leccion/b32-l01"); pg.wait_for_selector("audio", state="attached")
    ir("examen/7"); empezar(); x = contestar("7", mal=2); comprobar_sorteo(x, "7"); entregar(92); foto("7-etapa-7"); ir("perfil"); nivel("Intermedio", ["8", "final"]); foto("7-nivel")
    ir(""); assert not pg.locator(".llave").count(), "con la etapa 7 aprobada, la 8 está abierta"
    ir("examen/8"); ve("en preparación"); foto("7-en-preparacion"); assert not pg.locator("button.boton").count(); ir("logros"); foto("8-logros")


def preguntas():
    """Las preguntas de las lecciones se quedan marcadas."""
    A, B, C = "b01-l01", "b01-l02", "b01-l03"; qa, qb, qc = (LEC[x]["quiz"] for x in (A, B, C)); n = len(qa)
    campo = lambda i: pg.locator("fieldset").nth(i)
    def tocar(i, qs, bien=True): campo(i).locator("button").nth((qs[i]["c"] + (not bien)) % 3).click()
    def abrir(l): ir(f"leccion/{l}/preguntas"); pg.wait_for_selector("fieldset")
    def recargar(): pg.reload(); pg.wait_for_selector("fieldset")
    def marcadas(qs, si):
        for i, q in enumerate(qs):
            t, ok = campo(i).inner_text(), i in si
            assert (campo(i).locator(".opcion.bien > span:not(.pico)").all_inner_texts() == ["Correcta"]) == ok and (liso(q["e"]) in t) == ok and campo(i).locator("button").first.is_disabled() == ok, (i, si, t)
            assert ok or not campo(i).locator(".bien, .mal").count(), t
            if ok: assert liso(q["o"][q["c"]]) in campo(i).locator(".opcion.bien").inner_text()
    repetir = pg.locator("text=Repetir las preguntas")

    # Progreso antiguo: un pleno, una nota con fallos y una lección sin tocar
    viejo = {**hecho(), "quiz": {A: 1, B: 4 / len(qb)}, "logros": {"pleno": HOY}}
    poner(viejo); abrir(A); marcadas(qa, range(n)); ve(f"Has acertado {n} de {n}. Parte superada."); assert repetir.count() == 1; foto("1-pleno-antiguo")
    abrir(B); marcadas(qb, []); ve(f"Tu mejor resultado: 4 de {len(qb)}."); assert not repetir.count(); foto("2-nota-antigua")
    d = datos(); assert d["quiz"] == viejo["quiz"] and d["logros"]["pleno"] == HOY and B not in d["respuestas"]

    # Repetir: en blanco, sin perder nada, también al recargar
    abrir(A); repetir.click(); marcadas(qa, []); recargar(); marcadas(qa, []); assert datos()["quiz"][A] == 1; ve(f"Tu mejor resultado: {n} de {n}."); assert not repetir.count()
    for i in range(n): tocar(i, qa, bien=False)
    ve("Esta parte ya la tenías superada"); assert datos()["quiz"][A] == 1; recargar(); marcadas(qa, []); assert repetir.count() == 1

    # A medias: dos bien y una mal. Se guarda al contestar, y todavía no hay nota
    abrir(C); tocar(0, qc); tocar(1, qc, bien=False); assert campo(1).locator(".mal").count() == 1; tocar(3, qc); foto("3-a-medias"); assert C not in datos()["quiz"]
    recargar(); marcadas(qc, [0, 3]); ve(f"Has contestado 3 de {len(qc)}."); assert repetir.count() == 1; ir(""); abrir(C); marcadas(qc, [0, 3]); foto("4-a-medias-al-volver")
    # Termina con otro fallo: hay nota. Vuelve, corrige las falladas y sube hasta el pleno, sin repetir las buenas
    m = len(qc); tocar(2, qc, bien=False)
    for i in range(4, m): tocar(i, qc)
    assert abs(datos()["quiz"][C] - (m - 2) / m) < 1e-9; foto("5-con-fallos")
    recargar(); marcadas(qc, [i for i in range(m) if i not in (1, 2)]); ve("Puedes volver a intentar las que has fallado"); foto("6-con-fallos-al-volver")
    tocar(1, qc); assert abs(datos()["quiz"][C] - (m - 1) / m) < 1e-9; tocar(2, qc, bien=False); assert abs(datos()["quiz"][C] - (m - 1) / m) < 1e-9
    pg.click("text=Volver a intentar las falladas"); marcadas(qc, [i for i in range(m) if i != 2]); tocar(2, qc); assert datos()["quiz"][C] == 1; marcadas(qc, range(m)); recargar(); marcadas(qc, range(m)); foto("7-pleno")

    # Copias de seguridad: la nueva trae las respuestas, la antigua las deduce de los plenos
    pg.on("dialog", lambda x: x.accept()); copia = datos()
    for k, x in (("nueva", copia), ("antigua", viejo)):
        f = sal / f"copia-{que}-{k}.json"; f.write_text(json.dumps(x), encoding="utf-8"); poner({**hecho(), "nombre": "Otra"}); ir("perfil"); pg.locator("input[type=file]").set_input_files(f); pg.wait_for_selector("text=Progreso recuperado")
        d = datos(); assert d["quiz"] == x["quiz"]; abrir(C if k == "nueva" else A); marcadas(qc if k == "nueva" else qa, range(m if k == "nueva" else n))
        if k == "nueva": assert d["respuestas"] == copia["respuestas"]
    poner({**viejo, "respuestas": {A: 3, C: {"x": 1}}}); abrir(A); marcadas(qa, range(n)); abrir(C); marcadas(qc, [])          # datos estropeados

    # El curso cambia: a una pregunta se le cambia el texto, y en otra las respuestas cambian de sitio y la buena es otra
    poner(viejo); buena, otra = str(qa[1]["o"][qa[1]["c"]]), str(qa[1]["o"][(qa[1]["c"] + 1) % 3]); vez = []
    def cambiar(r):
        t = r.fetch().text()
        if qa[0]["p"] not in t or "teoria" not in t: return r.fulfill(body=t, content_type="text/javascript")
        assert buena in t and otra in t; vez.append(1)
        r.fulfill(body=t.replace(qa[0]["p"], "Texto nuevo").replace(buena, "@@").replace(otra, buena).replace("@@", otra), content_type="text/javascript")
    pg.route(re.compile(r"/assets/l01-"), cambiar); abrir(A); recargar(); assert vez; assert campo(0).locator("legend").inner_text() == "1. Texto nuevo"
    for i in range(n): assert campo(i).locator("button").first.is_disabled() == (i > 1), f"pregunta {i}"
    ve(f"Tu mejor resultado: {n} de {n}."); pg.unroute_all()


preguntasmovil = preguntas


def simulacro():
    """Los simulacros de certificación: con reloj, sin corregir hasta entregar y con el resultado por temas."""
    S = [i for i, l in LEC.items() if "simulacro" in l]; A, B = S[:2]; qs = LEC[A]["quiz"]; n = len(qs); campo = lambda i: pg.locator("fieldset").nth(i)
    hoja = lambda l=A: json.loads(pg.evaluate("k => localStorage.getItem(k)", f"sparky:simulacro:{l}") or "null")
    def abrir(l=A): ir(f"leccion/{l}/preguntas"); pg.wait_for_selector(".quiz")
    def entrega(b): pg.click("text=Entregar el simulacro"); foto("3-seguro"); pg.click(f"text={b}"); ve("Por temas")
    base = {**hecho(), "logros": {"examen-7": HOY}, "examenes": {str(k): resultado(str(k), 80) for k in range(1, 8)}}
    poner(base); abrir(); ve(f"{n} preguntas en {LEC[A]['simulacro']} minutos"); foto("1-portada"); pg.click("text=Empezar con reloj")
    # Nada se corrige al contestar, se puede cambiar, y nada cuenta todavía
    for i, q in enumerate(qs[:30]): campo(i).locator("button").nth((q["c"] + 1) % 4).click(); campo(i).locator("button").nth((q["c"] + (i < 5)) % 4).click()
    assert not pg.locator("fieldset .bien, fieldset .mal").count() and pg.locator("fieldset .elegida").count() == 30; ve(f"30 de {n} contestadas"); foto("2-en-curso")
    d = datos(); assert A not in d["quiz"] and A not in d.get("respuestas", {}); q0 = pg.locator("[role=timer]").inner_text(); assert re.fullmatch(r"1:(29|30):\d\d", q0), q0
    # Al recargar sigue todo, y el reloj no se para
    pg.reload(); pg.wait_for_selector("fieldset"); assert pg.locator("fieldset .elegida").count() == 30; pg.wait_for_timeout(1500); assert pg.locator("[role=timer]").inner_text() < q0
    # Con blancas avisa, y cuentan como fallo: 25 de 45 no llega
    entrega("Entregar igualmente"); ve(f"Has acertado 25 de {n}, un 55 %"); assert hoja() is None and abs(datos()["quiz"][A] - 25 / n) < 1e-9; foto("4-resultado")
    temas = Counter(q["tema"] for q in qs); bien = Counter(q["tema"] for q in qs[5:30])
    assert {x.locator("span").inner_text(): x.locator("b").inner_text() for x in pg.locator(".temas li").all()} == {t: f"{bien[t]} de {k}" for t, k in temas.items()}
    for i, q in enumerate(qs):
        t = campo(i).inner_text(); assert liso(q["e"]) in t and ("La dejaste en blanco" in t) == (i >= 30) and campo(i).locator(".mal").count() == (i < 5) and campo(i).locator(".bien").count() == 1, (i, t)
        assert liso(q["o"][q["c"]]) in campo(i).locator(".bien").inner_text() and campo(i).locator("a").get_attribute("href") == f"#/leccion/{q['repasa']}/teoria"
    # Otra vez, sin reloj y entera: sube la nota. Y otra peor no la baja
    pg.click("text=Hacerlo sin reloj"); assert not pg.locator("[role=timer]").count() and not pg.locator("fieldset .elegida").count()
    for i, q in enumerate(qs): campo(i).locator("button").nth(q["c"]).click()
    entrega("Sí, entregar"); ve("Parte superada"); assert datos()["quiz"][A] == 1
    pg.click("text=Hacerlo sin reloj"); entrega("Entregar igualmente"); ve("Esta parte ya la tenías superada"); ve(f"Tu mejor resultado: {n} de {n}"); assert datos()["quiz"][A] == 1
    # Se acaba el tiempo: se entrega solo, con la página abierta o al volver
    abrir(B); pg.click("text=Empezar con reloj"); campo(0).locator("button").nth(LEC[B]["quiz"][0]["c"]).click()
    poco = lambda ms: pg.evaluate("([k, ms]) => { const h = JSON.parse(localStorage.getItem(k)); h.fin = Date.now() + ms; localStorage.setItem(k, JSON.stringify(h)) }", [f"sparky:simulacro:{B}", ms])
    poco(4000); pg.reload(); pg.wait_for_selector(".reloj .poco"); foto("5-poco-tiempo"); ve("Se acabó el tiempo"); ve("Has acertado 1 de"); assert hoja(B) is None
    pg.click("text=Empezar con reloj"); poco(-60000); pg.reload(); ve("Se acabó el tiempo"); ve("Has acertado 0 de")
    # Una hoja estropeada no rompe la página, y los exámenes siguen como estaban
    pg.evaluate("k => localStorage.setItem(k, '{roto')", f"sparky:simulacro:{A}"); abrir(A); pg.reload(); ve("Empezar con reloj")
    assert datos()["examenes"] == base["examenes"]; nivel("Intermedio", ["8", "final"])


simulacromovil = simulacro


def movil(): nuevo()


def todasmovil():
    """Todas las preguntas y los ejercicios que pueden salir, para ver que ninguno se sale en el móvil. En el sorteo solo tocan unos pocos."""
    mal, n = [], 0
    for k in sorted({etapa(e) for e in EJ}):
        qs, es = [q for q in PREG if etapa(q) == k], [e for e in EJ if etapa(e) == k]
        poner(hecho(*range(1, k + 1)))
        for i in range(0, len(qs), 15):
            q = (qs[i:i + 15] + qs)[:15]; j = 2 * (i // 15) % len(es); d = datos()
            d["examenes"] = {str(k): {"mejor": 0, "vistas": [], "intento": {"preguntas": [{"id": x, "orden": [0, 1, 2]} for x in q], "r": {x: 0 for x in q}, "ejercicios": es[j:j + 2], "codigo": {}}}}
            pg.evaluate("([k, d]) => localStorage.setItem(k, JSON.stringify(d))", [CLAVE, d]); pg.goto(f"{URL}#/examen/{k}"); pg.reload(); pg.wait_for_selector(".en-curso .cm-editor")
            assert [x["id"] for x in datos()["examenes"][str(k)]["intento"]["preguntas"]] == q; n += 1
            mal += pg.evaluate("[...document.querySelectorAll('main fieldset, main .opcion, main .practica > *:not(.consola), main .practica header *')].filter(x => x.getBoundingClientRect().right > innerWidth || x.scrollWidth > x.clientWidth + 2 && getComputedStyle(x).overflowX === 'visible' && getComputedStyle(x).display !== 'inline').map(x => x.innerText.slice(0, 160))")
            if pg.evaluate("document.documentElement.scrollWidth > innerWidth"): mal.append(f"página: {q[0]}")
    assert n > 30 and not mal, mal


def final():
    ej = [e["id"] for l in LEC.values() for e in l["ejercicios"]]
    vistas = {str(n): [q for q in PREG if etapa(q) == n][:15] + [e for e in EJ if etapa(e) == n][:2] for n in range(1, 9)}
    ex = {k: resultado(k, 70 + 3 * int(k), vistas=v) for k, v in vistas.items()}
    # Cerrado: falta un ejercicio y un examen, y los enlaces llevan a ellos
    d = hecho(*range(1, 9), menos=ej[-1:]); poner({**d, "examenes": {**ex, "8": {"mejor": 60, "vistas": []}}}); ir("examen/final"); ve("Todavía está cerrado"); foto("1-cerrado")
    assert not pg.locator("button.boton").count() and pg.locator(".falta li a").count() == 2
    assert [a.get_attribute("href") for a in pg.locator(".falta li a").all()] == ["#/examen/8", f"#/ejercicios/{ej[-1]}"]
    poner({**d, "examenes": ex}); ir("examen/final"); ve("Todavía está cerrado"); poner({**hecho(*range(1, 9)), "examenes": {**ex, "8": {"mejor": 60, "vistas": []}}}); ir("examen/final"); ve("Todavía está cerrado")
    # Abierto. Los vídeos y las preguntas de las lecciones no cuentan.
    poner({**hecho(*range(1, 9)), "videos": {}, "quiz": {}, "examenes": ex}); ir(""); ve("Solo te queda el examen final"); foto("2-inicio"); ir("examen/final"); ve("Empezar el examen"); foto("3-abierto"); empezar()
    x = datos()["examenes"]["final"]["intento"]; comprobar_sorteo(x, "final"); ya = {i for v in vistas.values() for i in v}
    assert not ya & ({q["id"] for q in x["preguntas"]} | {*x["ejercicios"]}), "saca algo ya visto en los exámenes de etapa"
    contestar("final", mal=20, ejercicios=2); foto("4-en-curso"); entregar(40, True); foto("5-suspenso"); ir("certificado"); ve("cuando apruebes el examen final")
    ir("logros"); assert pg.locator(".medalla.gris").count() == 1; foto("6-logros")
    ir("examen/final"); empezar(); y = contestar("final", mal=3, ejercicios=3); comprobar_sorteo(y, "final")
    assert not {q["id"] for q in x["preguntas"]} & {q["id"] for q in y["preguntas"]} and not {*x["ejercicios"]} & {*y["ejercicios"]}
    entregar(84, True); foto("7-aprobado"); ir("logros"); assert not pg.locator(".medalla.gris").count(); foto("8-logros")
    poner({**hecho(*range(1, 9)), "examenes": datos()["examenes"]}); ve("Has terminado el curso"); ir("examen/final"); pg.click("text=Ver mi certificado"); pg.wait_for_selector("canvas"); pg.wait_for_timeout(2500); foto("9-certificado")
    for i, n in enumerate(("Íñigo Muñoz-Güell (prueba)", "Дарья Łukasz Ñandú", "Nombre Larguísimo De Prueba Con Muchos Apellidos Y Más Letras")):
        pg.fill("#quien", n)
        with pg.expect_download() as b: pg.click("text=Descargar en PDF")
        b.value.save_as(sal / f"certificado-{que}-{i}.pdf"); assert (sal / f"certificado-{que}-{i}.pdf").read_bytes()[:5] == b"%PDF-"


finalmovil = final
DUDOSO, DE_ANTES = "Este resultado no se puede comprobar. Repite el examen para que cuente.", "Conservas la medalla. Repite el examen para que cuente en tu nivel y en el certificado."
otra = lambda x, **c: {**json.loads(json.dumps(x)), **c}


def nivel(cual, faltan):
    """El nivel del perfil y los exámenes que pide para el siguiente."""
    ir("perfil"); ve("Nivel alcanzado en el curso"); c = pg.locator(".nivel-curso .cual"); assert (c.inner_text() if c.count() else None) == cual, (cual, pg.locator(".nivel-curso").inner_text())
    assert [a.get_attribute("href").split("/")[-1] for a in pg.locator(".nivel-curso .examen").all()] == faltan, faltan


def recuperar(d, nombre):
    """Lleva una copia a otro navegador, de verdad: uno sin nada guardado."""
    global pg
    f = sal / f"copia-{que}-{nombre}.json"; f.write_text(json.dumps(d), encoding="utf-8"); viejo = pg; pg = b.new_context(viewport=pg.viewport_size).new_page(); vigilar(pg); viejo.close()
    pg.goto(URL); pg.fill("#nombre", "Otra"); pg.click("text=Entrar"); pg.wait_for_selector("text=Hola, Otra"); ir("perfil"); pg.locator("input[type=file]").set_input_files(f); pg.wait_for_selector("text=Progreso recuperado")


def notas():
    """Resultados cambiados a mano, sin firma o de antes de que la hubiera, y copias de seguridad."""
    base = {**hecho(1), "logros": {"examen-1": HOY}}; TARDE = "2027-06-01"
    def con(x, **mas): poner({**base, **mas, "examenes": {"1": x}})
    def medalla(si): ir("logros"); assert pg.locator(".logros li.si .medalla").count() == si; assert pg.locator(".medalla[src*=candado]").count() == 8 - si
    def cerrada(si): ir("leccion/b06-l01"); (ve("La etapa 2 está cerrada") if si else pg.wait_for_selector("audio", state="attached"))
    def dudoso(foto_=None):
        ir("examen/1"); ve(DUDOSO); no(" %, tu mejor nota"); no("Enhorabuena"); foto_ and foto(foto_); medalla(0); ve(DUDOSO); nivel(None, ["1", "2"]); ve(DUDOSO); cerrada(True); ir(""); ve(DUDOSO)
        d = datos(); assert all(d[k] == base[k] for k in ("videos", "ejercicios", "quiz", "dias")) and d["logros"]["examen-1"] == HOY

    # Un examen de verdad: la firma de la web es la misma que hace Python, y dentro va lo entregado
    poner(base); ir("examen/1"); empezar(); x = contestar("1", mal=2, ejercicios=1); entregar(72, True); bueno = datos()["examenes"]["1"]; s = bueno["sello"]
    assert s["firma"] == firmar({k: v for k, v in s.items() if k != "firma"}) and [q for q, _ in s["entrega"]["preguntas"]] == [q["id"] for q in x["preguntas"]] and s["entrega"]["ejercicios"][0][1] and s["entrega"]["ejercicios"][1][1] is None
    no("no se puede comprobar"); medalla(1); nivel(None, ["2"]); foto("1-perfil-sin-nivel"); cerrada(False)

    # Cambiado a mano, de varias maneras
    con(otra(bueno, mejor=100)); dudoso("2-cambiada"); ir("perfil"); foto("3-perfil-cambiada")
    con(otra(bueno, mejor=100, sello={**s, "nota": 100})); dudoso()
    con(otra(bueno, aprobado="2025-01-01")); dudoso()
    con(otra(bueno, sello={**s, "firma": ""})); dudoso()
    con(otra(bueno, sello={**s, "entrega": {**s["entrega"], "ejercicios": []}})); dudoso()
    con({k: v for k, v in otra(bueno, aprobado=TARDE).items() if k != "sello"}); dudoso("4-sin-firma")          # firma borrada
    con(otra(bueno, sello=resultado("2", 72)["sello"])); dudoso()                                                 # la firma de otro examen
    con({"mejor": 100, "vistas": []}); dudoso()
    # Solo se ha cambiado el detalle del último intento: no se enseña, y la nota sigue contando
    con(otra(bueno, informe={**bueno["informe"], "nota": 100})); ir("examen/1"); ve("no se muestra"); no("100 %"); medalla(1); cerrada(False)
    # Lo que ya estaba empezado sigue abierto
    poner({**base, "videos": {**base["videos"], "b06-l01": True}, "examenes": {"1": otra(bueno, mejor=100)}}); cerrada(False); ir("leccion/b07-l01"); pg.wait_for_selector("audio", state="attached")
    # El mismo contenido con las claves en otro orden vale
    con(json.loads(json.dumps(bueno, sort_keys=True))); medalla(1)

    # Notas imposibles: ni se borran ni cuentan, y no se repiten al recargar
    for raro in (150, -3, "100", None):
        con(otra(bueno, mejor=raro)); dudoso(); d = datos()["examenes"]["1"]; assert d["apartado"] == [{"mejor": raro}] and d["sello"] == s and d["vistas"] == bueno["vistas"], d
    con(7); dudoso(); assert datos()["examenes"]["1"]["apartado"] == [7]
    con({"mejor": 150, "aprobado": HOY, "vistas": ["a"]}); dudoso("5-imposible"); pg.reload(); pg.wait_for_timeout(300); assert datos()["examenes"]["1"] == {"mejor": 0, "aprobado": HOY, "vistas": ["a"], "apartado": [{"mejor": 150}]}
    # Se repite: cuenta el nuevo, y lo anterior queda aparte
    con(otra(bueno, mejor=100)); ir("examen/1"); empezar(); contestar("1", mal=1); entregar(96); no("no se puede comprobar"); foto("6-repetido"); d = datos()["examenes"]["1"]
    assert d["mejor"] == 96 and d["apartado"][0]["mejor"] == 100 and d["apartado"][0]["sello"] == s, d; medalla(1)
    # Un fichero que ya no se entiende: se guarda una copia tal cual
    for roto in ('{"version": 1, "nombre": "Prue', json.dumps({**base, "examenes": 5})):
        poner(None); pg.evaluate("([k, t]) => localStorage.setItem(k, t)", [CLAVE, roto]); pg.reload(); pg.wait_for_selector("h1"); assert pg.evaluate("localStorage.getItem('sparky:progreso:aparte')") == roto

    # De antes, sin firma: medalla y etapa, pero no nivel
    viejo = {"mejor": 85, "aprobado": HOY, "vistas": []}
    con(viejo); ir("examen/1"); ve(DE_ANTES); ve("Aprobado con un 85 %"); foto("7-de-antes"); medalla(1); cerrada(False); nivel(None, ["1", "2"]); ve(DE_ANTES); assert datos()["examenes"]["1"] == viejo
    # Lo repite y saca menos: suspenso, y conserva la medalla. Luego aprueba con menos nota: ya cuenta, y la nota de antes no se pierde
    ir("examen/1"); empezar(); contestar("1", mal=9, ejercicios=1); entregar(44, True); ve(DE_ANTES); medalla(1); cerrada(False); d = datos()["examenes"]["1"]; assert d["mejor"] == 85 and d["sello"]["nota"] == 44 and d["sello"]["antes"] == {"mejor": 85, "aprobado": HOY}
    con(otra(d, sello={**d["sello"], "antes": {"mejor": 100, "aprobado": HOY}}, mejor=100)); dudoso(); con(d)
    ir("examen/1"); empezar(); contestar("1", mal=2, ejercicios=1); entregar(72, True); no(DE_ANTES); nivel(None, ["2"]); assert datos()["examenes"]["1"]["mejor"] == 85

    # Copias en otro navegador: la nueva, con su firma; una cambiada; y una de antes de que hubiera exámenes ni firmas
    copia = {**base, "examenes": {"1": bueno, "2": resultado("2", 88)}}; poner(copia); nivel("Básico", ["3", "4", "5"]); ve("Sabes limpiar, combinar y resumir tablas"); foto("8-basico")
    with pg.expect_download() as f: pg.click("text=Descargar mi progreso")
    f = json.loads(pathlib.Path(f.value.path()).read_text(encoding="utf-8")); assert f["examenes"] == copia["examenes"]
    recuperar(f, "nueva"); nivel("Básico", ["3", "4", "5"]); assert datos()["examenes"] == copia["examenes"]
    recuperar({**f, "examenes": {**f["examenes"], "2": otra(f["examenes"]["2"], mejor=99)}}, "cambiada"); nivel(None, ["2"]); ve(DUDOSO)
    recuperar({**base, "examenes": {"1": viejo}}, "de-antes"); nivel(None, ["1", "2"]); ir("examen/1"); ve(DE_ANTES)
    antigua = hecho(1); antigua["videos"]["b07-l03"] = True; recuperar(antigua, "antigua"); nivel(None, ["1", "2"]); cerrada(False); no("no se puede comprobar"); d = datos(); assert all(antigua[k] == d[k] for k in ("videos", "quiz", "ejercicios"))


notasmovil = notas


def niveles():
    """Los tres niveles y el certificado, con el curso inventado completo."""
    todo, r = hecho(*range(1, 9)), {str(k): resultado(str(k), 80 + k) for k in range(1, 9)}; r["final"] = resultado("final", 91); solo = lambda *k: {str(x): r[str(x)] for x in k}
    def cert(si): ir("certificado"); assert pg.locator("canvas").count() == si
    poner({**todo, "examenes": solo(1)}); nivel(None, ["2"]); poner({**todo, "examenes": solo(1, 3, 4, 5)}); nivel(None, ["2"])
    poner({**todo, "examenes": solo(1, 2)}); nivel("Básico", ["3", "4", "5"]); foto("1-basico")
    poner({**todo, "examenes": solo(1, 2, 3, 4)}); nivel("Básico", ["5"])
    poner({**todo, "examenes": solo(1, 2, 3, 4, 5)}); nivel("Intermedio", ["6", "7", "8", "final"]); foto("2-intermedio")
    poner({**todo, "examenes": solo(*range(1, 9))}); nivel("Intermedio", ["final"]); cert(0)
    poner({**todo, "examenes": r}); nivel("Avanzado", []); assert not pg.locator(".nivel-curso h3").count(); foto("3-avanzado"); cert(1); pg.wait_for_timeout(2000); foto("4-certificado")
    with pg.expect_download() as f: pg.click("text=Descargar en PDF")
    f.value.save_as(sal / f"certificado-{que}.pdf"); t = (sal / f"certificado-{que}.pdf").read_bytes().decode("latin-1"); assert "Nivel alcanzado en el curso: Avanzado" in t and "No está verificado" in t and "Examen final: 91 %" in t
    # Con uno de antes o uno cambiado no hay certificado, y se dice cuál repetir
    poner({**todo, "examenes": {**r, "3": {"mejor": 90, "aprobado": HOY, "vistas": []}}}); cert(0); ve(DE_ANTES); assert pg.locator("main .examen").count() == 1; foto("5-certificado-de-antes"); nivel("Básico", ["3"])
    poner({**todo, "examenes": {**r, "7": otra(r["7"], mejor=100)}}); cert(0); ve(DUDOSO); nivel("Intermedio", ["7"])
    poner({**todo, "examenes": {**r, "final": otra(r["final"], mejor=100)}}); cert(0); no("Has aprobado el examen final"); nivel("Intermedio", ["final"]); ir("logros"); assert pg.locator(".medalla.gris").count() == 1
    poner({**todo, "examenes": {**solo(1), "8": otra(r["8"], mejor=100)}}); ir("perfil"); ve("Otros resultados por repetir")


nivelesmovil = niveles


def vigilar(pg):
    pg.on("pageerror", lambda e: err.append(str(e))); pg.on("console", lambda m: m.type == "error" and err.append(m.text))
    pg.on("request", lambda r: r.url.startswith("http") and not r.url.startswith(URL) and fuera.add(r.url))

with sync_playwright() as p:
    b = p.chromium.launch(channel=os.environ.get("NAVEGADOR", "msedge") or None, args=["--mute-audio"])
    pg = b.new_page(viewport={"width": 390, "height": 800} if "movil" in que else {"width": 1280, "height": 860}); err, fuera = [], set(); vigilar(pg)
    try: globals()[que]()
    except BaseException: pg.screenshot(path=sal / f"examen-{que}-FALLO.png", full_page=True); print(f"FALLA {que}"); raise
    b.close()
print(que, "bien" if not err and not fuera else f"FALLO: errores {err}, fuera {fuera}"); sys.exit(bool(err or fuera))
