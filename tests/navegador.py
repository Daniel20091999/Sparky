"""Prueba la web compilada (npm run build && npm run preview). Uso: navegador.py recorrido-N|escenas-N|escenasmovil-N|movil carpeta"""
import json, os, pathlib, re, sys
import yaml
from playwright.sync_api import sync_playwright
RAIZ = pathlib.Path(__file__).resolve().parent.parent
(que, _, mitad), sal = sys.argv[1].partition('-'), pathlib.Path(sys.argv[2]); sal.mkdir(parents=True, exist_ok=True)
URL = os.environ.get("SPARKY_URL", "http://localhost:4173/")
LEC = [yaml.safe_load(f.read_text(encoding="utf-8")) for f in sorted((RAIZ / "content").glob("b*/l*.yaml"))]
TODAS, SOLO = LEC, os.environ.get("SOLO", "").split()
if SOLO: LEC = [l for l in LEC if l["id"].startswith(tuple(SOLO))]
PARTES = 4                                           # procesos en los que se reparten las lecciones


def entrar(pg):
    pg.goto(URL); pg.fill("#nombre", "Prueba"); pg.click("text=Entrar"); pg.wait_for_selector("text=Hola, Prueba")


def abrir_etapas(pg):
    """Da por aprobados los exámenes de etapa, para poder entrar en todas las lecciones. Los exámenes se prueban en examenes.py."""
    pg.evaluate("n => { const k = 'sparky:progreso', d = JSON.parse(localStorage.getItem(k)); for (let i = 1; i <= n; i++) d.examenes[i] = {mejor: 80, aprobado: '2026-01-15', vistas: []}; localStorage.setItem(k, JSON.stringify(d)) }", 8)
    pg.reload(); pg.wait_for_selector("text=Hola, Prueba")


def recorrido(pg):
    pg.goto(URL); pg.wait_for_timeout(500)
    if mitad == "0": pg.screenshot(path=sal / "1-bienvenida.png")
    bajadas = []; pg.on("request", lambda r: re.search(r"/assets/l\d+-", r.url) and bajadas.append(r.url))
    entrar(pg); pg.wait_for_timeout(400)
    if mitad == "0":
        pg.screenshot(path=sal / "2-inicio.png", full_page=True)
        abiertos = lambda: pg.evaluate("[...document.querySelectorAll('.bloque')].map(x => x.open)")
        assert abiertos()[:2] == [True, False], abiertos()          # solo el bloque que toca
        for i in (0, 1): pg.locator(".bloque > summary").nth(i).click()
        assert abiertos()[:2] == [False, True], abiertos()
        pg.reload(); pg.wait_for_selector(".bloque"); assert abiertos()[:2] == [False, True], "no recuerda los bloques"
        pg.locator(".bloque > summary").first.press("Enter"); assert abiertos()[0], "no se abre con el teclado"
    assert not bajadas, f"la portada descarga lecciones: {bajadas}"
    abrir_etapas(pg)
    for l in LEC[int(mitad)::PARTES]:
        pg.goto(f"{URL}#/leccion/{l['id']}"); pg.click(".gran-play"); pg.wait_for_function("document.querySelector('audio').currentTime > .3")
        pg.evaluate("(a => a.currentTime = a.duration - .5)(document.querySelector('audio'))")
        pg.wait_for_selector("text=Ver otra vez", timeout=8000)
        pg.goto(f"{URL}#/leccion/{l['id']}/preguntas")
        if "simulacro" in l: pg.click("text=Hacerlo sin reloj")
        for i, q in enumerate(l["quiz"]): pg.locator("fieldset").nth(i).locator("button").nth(q["c"]).click()
        if "simulacro" in l: pg.click("text=Entregar el simulacro"); pg.click("text=Sí, entregar")
        assert pg.locator("text=Parte superada").count() == 1, l["id"]
        pg.goto(f"{URL}#/leccion/{l['id']}/ejercicios")
        for i, e in enumerate(l["ejercicios"]):
            a = pg.locator(".practica").nth(i)
            if l is TODAS[0] and i == 0:
                a.locator("text=Ejecutar y corregir").click(); a.locator(".aviso.casi").wait_for(timeout=60000)
                pg.screenshot(path=sal / "3-ejercicio.png", full_page=True)
            ed = a.locator(".cm-content"); ed.click(); pg.keyboard.press("Control+a"); pg.keyboard.press("Delete")
            pg.evaluate("([t, i]) => { const d = new DataTransfer(); d.setData('text/plain', t); document.querySelectorAll('.cm-content')[i].dispatchEvent(new ClipboardEvent('paste', {clipboardData: d, bubbles: true, cancelable: true})) }", [e["solucion"], i])
            pg.keyboard.press("Control+Enter")
            a.locator(".aviso.bien").wait_for(timeout=60000)
        # El mismo ejercicio desde la página Ejercicios, que lo carga por otro camino. El código resuelto ya está guardado.
        pg.goto(f"{URL}#/ejercicios/{l['ejercicios'][-1]['id']}"); pg.locator(".practica").wait_for()
        pg.click("text=Ejecutar y corregir"); pg.locator(".aviso.bien").wait_for(timeout=60000)
        pg.goto(f"{URL}#/leccion/{l['id']}/ejercicios"); pg.locator(".practica").first.wait_for()
        assert len(bajadas) == 1, f"{l['id']} descarga {bajadas}"        # solo la suya, y una vez
        bajadas.clear(); print(l["id"], "completa")
    des = pg.evaluate('''async () => { const r = []; for (const e of document.querySelectorAll('.cm-editor')) { e.scrollIntoView(); await new Promise(f => setTimeout(f, 400));
      const g = e.querySelectorAll('.cm-lineNumbers .cm-gutterElement:not([style*=hidden])'), l = e.querySelectorAll('.cm-line');
      if (g[3] && l[3]) r.push(Math.abs(g[3].getBoundingClientRect().top - l[3].getBoundingClientRect().top)) } return r }''')
    if max(des, default=0) > 3: salen.append(("números de línea desalineados", des))
    if mitad != "0": return
    pg.route(re.compile(r"/assets/l\d+-"), lambda r: r.abort()); pg.reload(); pg.goto(f"{URL}#/leccion/{TODAS[1]['id']}")
    pg.wait_for_selector("text=No se ha podido descargar la lección"); pg.unroute_all(); err.clear(); print("avisa si no se descarga")
    pg.reload(); pg.goto(URL + "#/logros"); pg.wait_for_timeout(400); pg.screenshot(path=sal / "4-logros.png", full_page=True)
    print("logros:", pg.locator(".logros li.si b").all_inner_texts())
    pg.goto(URL + "#/"); pg.wait_for_timeout(300); print(pg.locator(".cifras").inner_text().replace("\n", " "))
    pg.goto(URL + "#/ejercicios/libre"); pg.locator(".cm-content").click(); pg.keyboard.press("Control+a"); pg.keyboard.type("while True: pass"); pg.keyboard.press("Control+Enter")
    pg.wait_for_selector("text=lo he detenido", timeout=40000); print("bucle infinito detenido")
    pg.click("text=Empezar de nuevo"); pg.click("button:text-is('Ejecutar')"); pg.wait_for_selector(".salida:has-text('120.0')", timeout=40000); print("se recupera")


def escenas(pg):
    chico = que == "escenasmovil"; entrar(pg); abrir_etapas(pg)
    for l in LEC[int(mitad)::PARTES]:
        t = json.loads((RAIZ / "public/audio" / f"{l['id']}.json").read_text(encoding="utf-8"))["pasos"]
        pg.goto(f"{URL}#/leccion/{l['id']}"); pg.wait_for_selector(".mandos"); pg.add_style_tag(content=".gran-play,.avisos{display:none!important}")
        pg.wait_for_function("document.querySelector('audio').readyState >= 1")
        for e in range(len(l["video"])):
            ult = [x for x in t if x["e"] == e][-1]
            pg.locator(".barra input").evaluate("(i, v) => { Object.getOwnPropertyDescriptor(HTMLInputElement.prototype, 'value').set.call(i, v); i.dispatchEvent(new Event('input', {bubbles: true})) }", str(ult["t"] + .4))
            pg.wait_for_timeout(1900)
            pg.locator(".escenario").screenshot(path=sal / f"{'movil-' if chico else ''}{l['id']}-{e}.png")
            mal = pg.evaluate("""() => { const m = document.querySelector('.escenario').getBoundingClientRect(), s = document.querySelector('.subtitulo').getBoundingClientRect();
              return [...document.querySelectorAll('.escena > *, .escena section, .escena pre, .escena td, .escena li, .escena .ficha, .es-interfaz')].filter(x => { const r = x.getBoundingClientRect(); return r.right > m.right || r.bottom > s.top + 4 || x.scrollWidth > x.clientWidth + 2 && x.tagName !== 'svg' || (x.className === 'es-interfaz' || x.classList.contains('ficha')) && x.scrollHeight > x.clientHeight + 2 }).map(x => x.tagName + '.' + x.className) }""")
            if mal: salen.append((l["id"], e, mal[:4]))
            if chico:           # en el móvil, además, que se pueda leer
                letra = pg.evaluate("""() => { const w = document.createTreeWalker(document.querySelector('.escena'), NodeFilter.SHOW_TEXT), r = []; while (w.nextNode()) { const x = w.currentNode, p = x.parentElement, g = p.closest('svg');
                  if (x.data.trim()) r.push(parseFloat(getComputedStyle(p).fontSize) * (g ? g.getBoundingClientRect().width / g.viewBox.baseVal.width : 1)) } return Math.min(...r) }""")
                if letra < 9.9: salen.append((l["id"], e, f"letra de {letra:.1f} px"))


escenasmovil = escenas


def movil(pg):
    entrar(pg)
    for n, r in [("inicio", ""), ("video", "leccion/b01-l01"), ("teoria", "leccion/b01-l04/teoria"), ("ejercicios", "leccion/b01-l04/ejercicios"), ("logros", "logros"), ("perfil", "perfil")]:
        pg.goto(URL + "#/" + r); pg.wait_for_timeout(700); pg.screenshot(path=sal / f"movil-{n}.png")
        a = pg.evaluate("[document.documentElement.scrollWidth, innerWidth]")
        if a[0] > a[1]: salen.append((n, a))


with sync_playwright() as p:
    b = p.chromium.launch(channel=os.environ.get("NAVEGADOR", "msedge") or None, args=["--autoplay-policy=no-user-gesture-required", "--mute-audio"])
    pg = b.new_page(viewport={"width": 390, "height": 800} if "movil" in que else {"width": 1280, "height": 860})
    err, salen = [], []; globals().update(salen=salen, err=err); pg.on("pageerror", lambda e: err.append(str(e))); pg.on("console", lambda m: m.type == "error" and err.append(m.text))
    fuera = set(); pg.on("request", lambda r: r.url.startswith("http") and not r.url.startswith(URL) and fuera.add(r.url))
    globals()[que](pg)
    print(que, "| errores:", err, "| peticiones externas:", fuera)
    b.close()
if err or salen or fuera: sys.exit(f"FALLO: {salen}")
