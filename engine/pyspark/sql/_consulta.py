"""spark.sql: el texto de una consulta, convertido en las mismas operaciones que se escriben con la API.

Dos fases. `Lector` lee el texto y saca un arbol: aqui saltan los errores de sintaxis. `Plan` recorre el arbol en el orden
en que Spark lo ejecuta (FROM, WHERE, GROUP BY, HAVING, SELECT, ORDER BY, LIMIT) y va encadenando DataFrames: aqui saltan
los de analisis.
"""
import copy
import functools
import re
import string
import uuid
from types import SimpleNamespace as Nodo

from pyspark.errors import AnalysisException, NoSimulado, ParseException, PySparkTypeError, PySparkValueError, SparkRuntimeException
from pyspark.sql import _anidados as A, _arbol as T, _catalogo, _expr as X
from pyspark.sql.types import ENTEROS, BooleanType, StringType, StructField, StructType

# Palabras que cierran una lista y no pueden ser un alias escrito sin AS... salvo que no quede nada detras, como en Spark
FIN = {"select", "from", "where", "group", "having", "order", "limit", "offset", "union", "except", "minus", "intersect", "window", "qualify", "lateral", "sort", "cluster", "distribute"}
FIN_TABLA = FIN | {"join", "inner", "left", "right", "full", "cross", "semi", "anti", "natural", "on", "using", "pivot", "unpivot", "tablesample"}
OTRAS = {"insert", "update", "delete", "merge", "alter", "truncate", "set", "reset", "use", "cache", "uncache", "refresh", "analyze", "call", "grant", "revoke",
         "declare", "execute", "begin", "load", "msck", "comment", "optimize", "vacuum"}
_UNIONES = {"inner": "inner", "cross": "cross", "left": "left", "right": "right", "full": "full", "semi": "semi", "anti": "anti"}


class Tupla(X.Estructura):
    """(id, tipo), a la izquierda de un IN."""
    def __init__(self, hijos): super().__init__(hijos, True)


# ---------------------------------------------------------------- Lector
class Pistas(dict):
    """Las pistas de un SELECT: tabla -> pista. `escritas` las guarda como venian, para el plan."""
    def __init__(self): self.escritas = []


class Lector(X.Analizador):
    def __init__(self, s, params=None):
        super().__init__(s)
        self.params, self.ventanas = params, {}
        marcas = [i for i, (k, v) in enumerate(self.t) if k == "op" and (v == "?" or v == ":" and (not i or self.pos[i - 1] + len(self.t[i - 1][1]) != self.pos[i]))]          # v:campo no es un parametro
        if len({self.t[i][1] for i in marcas}) > 1:
            raise AnalysisException("INVALID_QUERY_MIXED_QUERY_PARAMETERS", "Parameterized query must either use positional, or named parameters, but not both.", "42613")
        self.puesto = {i: n for n, i in enumerate(marcas)}

    def error(self, cerca=None, clase="PARSE_SYNTAX_ERROR", texto=None, estado="42601"):
        """Como el de Spark: dice donde, y dibuja la consulta con una marca debajo."""
        p = self.pos[self.i] if self.i < len(self.pos) else len(self.s.rstrip())
        cerca = cerca or (f"'{self.t[self.i][1]}'" if self.i < len(self.t) else "end of input")
        antes = self.s[:p]
        n, col = antes.count("\n") + 1, p - (antes.rfind("\n") + 1)
        lineas = self.s.split("\n")
        x = ParseException(clase, texto or f"Syntax error at or near {cerca}.", estado)
        x.args = (x.args[0] + f" (line {n}, pos {col})\n\n== SQL ==\n" + "\n".join([*lineas[:n], "-" * col + "^^^", *lineas[n:]]) + "\n",)
        raise x

    def sigue(self, *vals, a=1): return self.i + a < len(self.t) and self.t[self.i + a][1].lower() in vals and self.t[self.i + a][0] in ("id", "op")
    def exige_todas(self, *vs):
        for v in vs: self.exige(v)

    def nombre(self):
        """Un nombre suelto o entre acentos graves."""
        if not self.es("id"): self.error()
        self.i += 1
        return self.t[self.i - 1][1].strip("`")

    def lista(self, uno):
        sal = [uno()]
        while self.toma(","): sal.append(uno())
        return sal

    def nombres(self):
        """(a, b, c)"""
        self.exige("("); ns = self.lista(self.nombre); self.exige(")")
        return ns

    def alias(self, fin):
        if self.toma("as"): return self.nombre()
        if not self.es("id"): return None
        ultima = self.i + 1 >= len(self.t) or self.t[self.i + 1][1] == ")"
        return self.nombre() if ultima or not self.mira(*fin) else None

    # --- expresiones: lo que solo existe dentro de una consulta
    def param(self):
        tipo, i = self.t[self.i][1], self.i
        self.i += 1
        if tipo == ":": n = self.nombre(); hay = isinstance(self.params, dict) and n in self.params
        else: n = self.puesto[i]; hay = isinstance(self.params, list) and n < len(self.params)
        if not hay:
            raise AnalysisException("UNBOUND_SQL_PARAMETER", f"Found the unbound parameter: {n if tipo == ':' else f'_{self.pos[i]}'}. Please, fix `args` and provide a mapping of the parameter to either a "
                                    "SQL literal or collection constructor functions such as `map()`, `array()`, `struct()`.", "42P02")
        from pyspark.sql import functions as F
        v = self.params[n]
        if isinstance(v, list): v = F.array(*map(F.lit, v))
        return copy.copy(getattr(v, "_e", None) or F.lit(v)._e)

    def identificador(self):
        """IDENTIFIER(:tabla): un texto que se usa como nombre."""
        self.i += 2
        e = self.o(); self.exige(")")
        if not isinstance(e, X.Lit) or not isinstance(e.v, str): raise NoSimulado("IDENTIFIER con algo que no es un texto")
        return e.v

    def atomo(self):
        if self.mira(":", "?"): return self.param()
        if self.mira("("):
            if self.sigue("select", "with", "from", "values", "table") and not self.sigue(",", ")", a=2): return Escalar(self.entre_parentesis())
            k = self.i; self.i += 1
            es = self.lista(self.o)
            if len(es) > 1: self.exige(")"); return Tupla(es)
            self.i = k
        if self.mira("identifier") and self.sigue("("): return X.Col(self.identificador())
        if self.mira("exists") and self.sigue("(") and self.sigue("select", "with", "from", a=2): self.i += 1; return Existe(self.entre_parentesis())
        return super().atomo()

    def entre_parentesis(self):
        self.exige("("); q = self.consulta(); self.exige(")")
        return q

    def en(self, e):
        if self.mira("(") and self.sigue("select", "with", "from", "values", "table"): return EnConsulta(e, self.entre_parentesis())
        return super().en(e)

    def ventana(self, e):
        from pyspark.sql.window import Ventana
        entre = self.mira("(") and self.i + 2 < len(self.t) and self.t[self.i + 1][0] == "id" and self.t[self.i + 2][1] == ")"
        if self.mira("(") and not entre: return super().ventana(e)
        if entre: self.i += 1
        n = self.nombre()
        if entre: self.exige(")")
        if n.lower() not in self.ventanas:
            raise AnalysisException("MISSING_WINDOW_SPECIFICATION", f"Window specification is not defined in the WINDOW clause for {n}. For more information about WINDOW clauses, please refer to "
                                    "'https://spark.apache.org/docs/latest/sql-ref-syntax-qry-select-window.html'.", "42P20")
        return Ventana(e, self.ventanas[n.lower()])

    def definir_ventanas(self):
        """WINDOW w AS (...) va detras, pero hace falta saberlo ya al leer el SELECT: se busca en este mismo nivel de parentesis."""
        hondo, vuelve, antes = 0, self.i, self.ventanas
        self.ventanas = {}
        for k in range(self.i, len(self.t)):
            tipo, v = self.t[k]
            v = v.lower() if tipo in ("id", "op") else ""
            hondo += (v == "(") - (v == ")")
            if hondo < 0 or not hondo and v in ("union", "except", "minus", "intersect"): break
            if not hondo and v == "window" and k + 2 < len(self.t) and self.t[k + 2][1].lower() == "as":
                self.i = k; self.clausula_ventanas(); break
        self.i = vuelve
        return antes

    def clausula_ventanas(self):
        self.exige("window"); vistas = {}
        def una():
            n = self.nombre().lower(); self.exige("as")
            if n in vistas: self.error(clase="INVALID_SQL_SYNTAX.REPETITIVE_WINDOW_DEFINITION", texto=f"Invalid SQL syntax: The definition of window `{n}` is repetitive.", estado="42000")
            vistas[n] = self.ventanas[n] = self.espec()
        self.lista(una)

    # --- consultas
    def sentencia(self):
        if not self.t: self.error(clase="PARSE_EMPTY_STATEMENT", texto="Syntax error, unexpected empty statement.", estado="42617")
        r = self.orden() or self.consulta()
        self.toma(";")
        if self.i < len(self.t): self.error()
        return r

    def orden(self):
        """Lo que no es una consulta: crear, llenar y borrar tablas, y ver que hay."""
        return _catalogo.leer_orden(self)

    def con(self):
        """WITH a AS (...), b AS (...)"""
        ctes = []
        if self.toma("with"):
            if self.mira("recursive"): raise NoSimulado("WITH RECURSIVE")
            def una():
                n = self.nombre(); cols = self.nombres() if self.mira("(") else None
                if n.lower() in [c.nombre.lower() for c in ctes]:
                    self.error(clase="DUPLICATED_CTE_NAMES", texto=f"CTE definition can't have duplicate names: `{n}`.", estado="42602")
                self.exige("as"); ctes.append(Nodo(nombre=n, cols=cols, q=self.entre_parentesis()))
            self.lista(una)
        return ctes

    def consulta(self):
        q = Nodo(que="consulta", ctes=self.con(), cuerpo=self.conjuntos(), orden=[], limite=None, salto=None)
        if self.mira("sort", "cluster", "distribute"): raise NoSimulado(f"{self.t[self.i][1].upper()} BY")
        antes = getattr(q.cuerpo, "ventanas", {})
        self.ventanas, fuera = antes, self.ventanas
        if self.toma("order"):
            self.exige("by")
            if self.mira("all") and not self.sigue(".", "("): self.i += 1; q.orden = [X.Orden(None, self.toma("asc", "desc") != "desc")]
            else: q.orden = self.ordenes()
        if self.mira("window"): self.clausula_ventanas()
        self.ventanas = fuera
        if self.toma("limit") and not self.toma("all"): q.limite = self.o()
        if self.toma("offset"): q.salto = self.o()
        if self.mira("|>"): raise NoSimulado("La sintaxis de tuberías, |>,")
        return q

    def _encadenar(self, uno, *ops):
        a = uno()
        while op := self.toma(*ops):
            todo = self.toma("all", "distinct") == "all"
            a = Nodo(que="conjunto", op="except" if op == "minus" else op, todo=todo, a=a, b=uno())
        return a

    def conjuntos(self): return self._encadenar(lambda: self._encadenar(self.pieza, "intersect"), "union", "except", "minus")

    def pieza(self):
        if self.mira("("): return self.entre_parentesis()
        if self.toma("table"): return Nodo(que="select", items=[X.Col("*")], de=Nodo(que="tabla", partes=self.nombre_tabla(), alias=None, cols=None), **self.vacio())
        if self.mira("values"): return self.valores()
        if not self.mira("select", "from"): self.error()
        antes = self.definir_ventanas()
        de = None
        if self.toma("from"): de = self.relaciones()          # FROM c SELECT id: tambien vale en este orden
        s = Nodo(que="select", items=[X.Col("*")], de=de, **self.vacio())
        if self.toma("select"):
            s.pistas = self.pistas()
            s.distinto = self.toma("distinct", "all") == "distinct"
            if self.mira("from") and self.i + 1 < len(self.t): sin_columna("FROM")          # a Spark le parece una columna que se llama FROM
            if self.i >= len(self.t): self.error()
            s.items = self.lista(self.elemento)
            if self.toma("from"): s.de = self.relaciones()
        if self.toma("where"): s.donde = self.o()
        if self.mira("group") and self.sigue("by"): self.i += 2; self.grupo(s)
        if self.toma("having"): s.teniendo = self.o()
        if self.mira("window"): self.clausula_ventanas()
        if self.toma("qualify"): s.cualifica = self.o()          # en este orden: al reves, Spark ya no admite ORDER BY detras
        s.ventanas, self.ventanas = self.ventanas, antes
        return s

    def vacio(self): return dict(distinto=False, donde=None, claves=None, juegos=None, teniendo=None, cualifica=None, pistas=(), ventanas={})

    def pistas(self):
        """/*+ BROADCAST(c), MERGE(m) */: que pista lleva cada tabla. Si una se repite, manda la primera."""
        import re
        from pyspark.sql._nucleo import PISTAS
        sal = Pistas()
        while self.es("hint"):
            for n, args in re.findall(r"(\w+)\s*\(([^)]*)\)", self.t[self.i][1]):
                if que := PISTAS.get(n.lower()):
                    sal.escritas.append((n.upper(), [a.strip().lower() for a in args.split(",")]))
                    for a in sal.escritas[-1][1]: sal.setdefault(a, que)
            self.i += 1
        return sal

    def elemento(self):
        k = self.i          # * y tabla.*
        if self.toma("*"): return X.Col("*")
        if self.mira("from") and k and self.t[k - 1][1] == ",":
            raise AnalysisException("TRAILING_COMMA_IN_SELECT", "Trailing comma detected in SELECT clause. Remove the trailing comma before the FROM clause.", "42601")
        while self.es("id") and self.sigue("."):
            self.i += 2
            if self.toma("*"): return X.Col("".join(v for _, v in self.t[k:self.i]))
        self.i = k
        e = self.o()
        if self.mira("as") and self.sigue("("): self.i += 1; return X.AliasVarios(e, self.entre_comas())
        n = self.alias(FIN)
        return X.Alias(e, n) if n else e

    def grupo(self, s):
        """Claves de GROUP BY. `juegos` son los de ROLLUP, CUBE y GROUPING SETS: listas de claves que se conservan en cada nivel."""
        s.claves = []
        if self.mira("all") and not self.sigue(".", "("): self.i += 1; s.claves = "todas"; return
        def varias():
            if self.toma("("):
                es = [] if self.mira(")") else self.lista(self.o)
                self.exige(")")
                return es
            return [self.o()]
        def poner(nuevos): s.juegos = [a + b for a in (s.juegos if s.juegos is not None else [[]]) for b in nuevos]
        def prefijos(es): return [es[:n] for n in range(len(es), -1, -1)]
        def todas(es): return [[e for j, e in enumerate(es) if not g >> len(es) - 1 - j & 1] for g in range(2 ** len(es))]
        def una():
            if (v := self.mira("rollup", "cube")) and self.sigue("("):
                self.i += 1; es = varias(); s.claves += es; poner((prefijos if v == "rollup" else todas)(es)); return
            if self.mira("grouping") and self.sigue("sets"):
                self.i += 2; self.exige("("); js = self.lista(varias); self.exige(")")
                s.claves += [e for j in js for e in j]; poner(js); return
            e = self.o()
            s.claves.append(e)
            if s.juegos is not None: s.juegos = [j + [e] for j in s.juegos]
            else: sueltas.append(e)
        sueltas = []
        self.lista(una)
        if s.juegos is not None and sueltas: s.juegos = [sueltas + j for j in s.juegos]
        if self.mira("grouping") and self.sigue("sets"): self.i += 2; self.exige("("); s.juegos = self.lista(varias); self.exige(")")
        if self.toma("with"): s.juegos = (prefijos if self.toma("rollup") else (self.exige("cube") or todas))(s.claves)

    def valores(self):
        self.exige("values")
        def fila():
            e = self.o()
            return list(e.hijos) if isinstance(e, Tupla) else [e]
        return Nodo(que="valores", filas=self.lista(fila))

    def nombre_tabla(self):
        if self.mira("identifier") and self.sigue("("): return X._partir(self.identificador())
        ns = [self.nombre()]
        while self.toma("."): ns.append(self.nombre())
        return ns

    def arg(self):
        """Un argumento. TABLE(movimientos) PARTITION BY cuenta ORDER BY fecha es una tabla entera."""
        if not (self.mira("table") and self.sigue("(")): return super().arg()
        from pyspark.sql._udtf import TablaSql
        self.i += 2
        n = Nodo(que="sub", q=self.consulta(), alias=None, cols=None) if self.mira("select", "with", "from", "values") else Nodo(que="tabla", partes=self.nombre_tabla(), alias=None, cols=None)
        self.exige(")")
        claves, orden, una, par = [], [], False, False
        def varias(cual, xs):
            """Con mas de una columna, Spark exige parentesis: si no, no se sabe donde acaba el argumento."""
            if not par and len(xs) > 1: self.error(clase="INVALID_SQL_SYNTAX.INVALID_TABLE_FUNCTION_TABLE_ARGUMENT_PARTITIONING", estado="42000", texto=f"Invalid SQL syntax: The table function call includes a table argument with an invalid partitioning/ordering specification: the {cual} BY clause included multiple expressions without parentheses surrounding them; please add parentheses around these expressions and then retry the query again.")
            return xs
        if self.toma("partition"): self.exige("by"); par = self.toma("("); claves = varias("PARTITION", self.lista(self.o)); par and self.exige(")")
        elif self.toma("with"): self.exige_todas("single", "partition"); una = True
        if self.toma("order"): self.exige("by"); par = self.toma("("); orden = varias("ORDER", self.ordenes()); par and self.exige(")")
        return TablaSql(n, claves, orden, una)

    def solo_tabla(self):
        ns = self.nombre_tabla()
        return ns if self.i >= len(self.t) else self.error()

    def con_alias(self, r):
        r.alias = self.alias(FIN_TABLA)
        r.cols = self.nombres() if r.alias and self.mira("(") else None
        if self.mira("pivot", "unpivot", "tablesample"): raise NoSimulado(f"{self.t[self.i][1].upper()} dentro de una consulta SQL")
        return r

    def relacion(self):
        if self.toma("lateral"): return Nodo(que="lateral", r=self.relacion(), alias=None)
        if self.toma("("):
            if self.mira("select", "with", "from", "values", "table") or self.mira("("): r = Nodo(que="sub", q=self.consulta())
            else: r = Nodo(que="grupo", r=self.relaciones())
            self.exige(")")
            return self.con_alias(r)
        if self.mira("values") and (self.sigue("(") or self.i + 1 < len(self.t) and self.t[self.i + 1][0] in ("num", "str")): return self.con_alias(Nodo(que="sub", q=self.valores()))
        if self.mira("range") and self.sigue("("):
            self.i += 2; args = self.lista(self.o); self.exige(")")
            return self.con_alias(Nodo(que="rango", args=[a.ev(()) for a in args]))
        if self.mira(*(FIN_TABLA - {"left", "right"})): self.error()
        k, partes = self.i, self.nombre_tabla()
        from pyspark.sql import _delta
        if (v := _delta.cuando(self)) is not None: return self.con_alias(Nodo(que="en_su_dia", partes=partes, cuando=v))
        if self.mira("("):
            self.i = k
            try: e = self.atomo()
            except AnalysisException as x:
                if x.getCondition() != "UNRESOLVED_ROUTINE" or f"`{partes[-1].lower()}`" not in str(x): raise
                raise AnalysisException("UNRESOLVABLE_TABLE_VALUED_FUNCTION", f"Could not resolve `{partes[-1].lower()}` to a table-valued function.\nPlease make sure that `{partes[-1].lower()}` is defined as a table-valued function and that all required parameters are provided correctly.\n"
                                        f"If `{partes[-1].lower()}` is not defined, please create the table-valued function before using it.\nFor more information about defining table-valued functions, please refer to the Apache Spark documentation.", "42883") from None
            return self.con_alias(Nodo(que="generada", e=e, n=partes[-1]))
        return self.con_alias(Nodo(que="tabla", partes=partes))

    def relaciones(self):
        r = self.uniones()
        while self.toma(","): r = Nodo(que="union", tipo="inner", a=r, b=self.uniones(), on=None, using=None, natural=False)
        while self.mira("lateral"):          # LATERAL VIEW [OUTER] explode(lista) tabla AS columna
            self.i += 1; self.exige("view")
            fuera, k = bool(self.toma("outer")), self.i
            nom = self.nombre(); self.i = k
            try: e = self.atomo()
            except AnalysisException as x:
                if x.getCondition() != "UNRESOLVED_ROUTINE": raise
                raise AnalysisException("ROUTINE_NOT_FOUND", f"The routine `default`.`{nom}` cannot be found. Verify the spelling and correctness of the schema and catalog.", "42883") from None
            t = None if self.mira("as") else self.nombre()
            cols = self.lista(self.nombre) if self.toma("as") else None
            r = Nodo(que="vista_lateral", r=r, e=e, n=nom, fuera=fuera, tabla=t, cols=cols)
        return r

    def uniones(self):
        r = self.relacion()
        while True:
            k = self.i
            natural, tipo = bool(self.toma("natural")), self.toma(*_UNIONES)
            if tipo == "left" and (otro := self.toma("semi", "anti")): tipo = otro
            elif tipo in ("left", "right", "full"): self.toma("outer")
            if not self.toma("join"):
                if self.i != k: self.error()
                return r
            b, on, using = self.relacion(), None, None
            if self.toma("on"): on = self.o()
            elif self.toma("using"): using = self.nombres()
            r = Nodo(que="union", tipo=_UNIONES[tipo or "inner"], a=r, b=b, on=on, using=using, natural=natural)


def sin_columna(n):
    raise AnalysisException("UNRESOLVED_COLUMN.WITHOUT_SUGGESTION", f"A column, variable, or function parameter with name `{n}` cannot be resolved.", "42703")


# ---------------------------------------------------------------- Subconsultas
class Externa(X.Expr):
    """Dentro de una subconsulta, una columna de la consulta de fuera. Su valor lo pone la fila que se esta mirando."""
    def __init__(self, c, esq, caja):
        self.t, self.anulable = c._buscar(esq)
        self.i, self.camino, self.caja, self.txt = c.i, c.camino, caja, c.nombre()
        self.corto = esq[c.i].name
    def nombre(self): return f"outer({self.txt})"
    def tipo(self, esq): return self.t
    def nulo(self, esq): return self.anulable
    def ev(self, _):
        v = self.caja["f"][self.i]
        for k in self.camino: v = X.sacar(v, k)
        return v


class Subconsulta(X.Expr):
    """Una consulta entre parentesis dentro de una expresion. Se planifica al saber que columnas hay fuera, y se calcula una
    vez por cada combinacion distinta de las que usa: si no usa ninguna, una sola vez."""
    plan = _esq = None
    def __init__(self, q, h=None): self.q, self.hijos = q, (h,) if h is not None else ()

    def con(self, plan, hijos):
        c = copy.copy(self)
        c.plan, c.hijos, c._esq = plan, tuple(hijos), None
        return c

    def preparar(self, esq):
        if self._esq is esq: return
        self._esq, self.caja, self.usa, self.memo = esq, {}, [], {}
        p = self.plan or Plan(X._sesion())
        self.d = Plan(p.sesion, p.ctes, [(esq, self.caja, self.usa), *p.fuera]).consulta(self.q)

    def ligar(self, esq):
        self.preparar(esq)
        return super().ligar(esq)

    def filas(self, f):
        self.caja["f"] = f
        k = tuple(X.igualar(e.ev(None)) for e in self.usa)
        if k not in self.memo: self.memo[k] = [x for p in self.d._partes() for x in p]
        return self.memo[k]

    def externas(self): return ", ".join(dict.fromkeys(e.corto for e in getattr(self, "usa", [])))


class Escalar(Subconsulta):
    def nombre(self): return f"scalarsubquery({self.externas()})"

    def tipo(self, esq):
        self.preparar(esq)
        n = len(self.d.columns)
        if n != 1:
            raise AnalysisException("INVALID_SUBQUERY_EXPRESSION.SCALAR_SUBQUERY_RETURN_MORE_THAN_ONE_OUTPUT_COLUMN", f"Invalid subquery: Scalar subquery must return only one column, but got {n}.", "42823")
        return self.d.schema[0].dataType

    def ev(self, f):
        r = self.filas(f)
        if len(r) > 1: raise SparkRuntimeException("SCALAR_SUBQUERY_TOO_MANY_ROWS", "More than one row returned by a subquery used as an expression.", "21000")
        return r[0][0] if r else None


class Existe(Subconsulta):
    def nombre(self): return f"exists({self.externas()})"
    def tipo(self, esq): self.preparar(esq); return X.BOOL
    def nulo(self, esq): return False
    def ev(self, f): return bool(self.filas(f))


class EnConsulta(Subconsulta):
    def __init__(self, h, q): super().__init__(q, h); self._id = X.Id()
    def nombre(self): return f"({self.hijos[0].nombre()} IN (listquery({self.externas()})))"
    def nulo(self, esq): self.preparar(esq); return self.hijos[0].nulo(esq) or any(f.nullable for f in self.d.schema)

    def tipo(self, esq):
        self.preparar(esq)
        h, t = self.hijos[0], self.hijos[0].tipo(esq)
        izq = list(zip(h.hijos, t)) if isinstance(h, Tupla) else [(h, StructField("x", t))]
        mal = f'Cannot resolve "{self.nombre()}" due to data type mismatch: '
        if len(izq) != len(self.d.columns):
            raise AnalysisException("DATATYPE_MISMATCH.IN_SUBQUERY_LENGTH_MISMATCH", mal + "The number of columns in the left hand side of an IN subquery does not match the number of columns in the output of "
                                    f"subquery. Left hand side columns(length: {len(izq)}): [{', '.join(chr(34) + e.nombre() + chr(34) for e, _ in izq)}], right hand side columns(length: "
                                    f"{len(self.d.columns)}): [{', '.join(chr(34) + c + chr(34) for c in self.d.columns)}].", "42K09")
        self.cs = [X.comun(a.dataType, b.dataType) for (_, a), b in zip(izq, self.d.schema)]
        if None in self.cs:
            raise AnalysisException("DATATYPE_MISMATCH.IN_SUBQUERY_DATA_TYPE_MISMATCH", mal + "The data type of one or more elements in the left hand side of an IN subquery is not compatible with the data type of the "
                                    "output of the subquery. Mismatched columns: [" + ", ".join(f'"{e.nombre()}:{a.dataType.sql}, {b.name}:{b.dataType.sql}"' for (e, a), b, c in zip(izq, self.d.schema, self.cs) if c is None)
                                    + '], left side: [' + ", ".join(f'"{a.dataType.sql}"' for _, a in izq) + "], right side: [" + ", ".join(f'"{b.dataType.sql}"' for b in self.d.schema) + "].", "42K09")
        return X.BOOL

    def ev(self, f):
        x = self.hijos[0].ev(f)
        x = x if isinstance(self.hijos[0], Tupla) else (x,)
        duda = False
        for fila in self.filas(f):
            pares = [None if a is None or b is None else X.medida(X.convertir(a, c)) == X.medida(X.convertir(b, c)) for a, b, c in zip(x, fila, self.cs)]
            if all(p is True for p in pares): return True
            duda = duda or False not in pares
        return None if duda else False


# ---------------------------------------------------------------- Plan
def cambiar(e, f):
    """Copia del arbol con f(nodo) en lugar de cada nodo para el que f no devuelve None."""
    r = f(e)
    if r is not None: return r
    if not e.hijos and not isinstance(e, Subconsulta): return e
    c = copy.copy(e)
    c.hijos = tuple(cambiar(h, f) for h in e.hijos)
    return c


def hay(c, esq):
    """¿Esta la columna en el esquema? Una ambigua si esta: ya fallara al usarla."""
    try: copy.copy(c)._buscar(esq)
    except AnalysisException as x: return not x.getCondition().startswith("UNRESOLVED_COLUMN")
    return True


def firma(l):
    """Dos expresiones ya ligadas son la misma si coinciden sus firmas, se escriban como se escriban sus tablas."""
    if isinstance(l, X.Col): return ("col", l.i, *map(str, l.camino))
    return (l.nombre(), *map(firma, l.hijos))


def con_tabla(e, esq):
    """La expresion con el nombre de la tabla delante de cada columna, como la escriben algunos errores."""
    def f(c):
        if not isinstance(c, X.Col) or not hay(c, esq): return None
        d = copy.copy(c); d._buscar(esq)
        return X.Col(".".join(f"`{p}`" for p in X._calif(esq, d.i)))
    return cambiar(e, f).nombre()


def no_en_operador(op, malas):
    raise AnalysisException("UNSUPPORTED_EXPR_FOR_OPERATOR", f"The query operator {op} contains one or more unsupported expressions.\nConsider to rewrite it to avoid window functions, aggregate functions, and "
                            f"generator functions in the WHERE clause.\nInvalid expressions: [{', '.join(malas)}]", "42K0E")


def titulo(e, esq):
    """Como se llamara la columna. Algunos nombres dependen de los tipos, asi que se intenta ligar antes."""
    try: return e.ligar(esq).titulo()
    except Exception:
        for c in e.cols():
            if hay(c, esq): c._buscar(esq)
        return e.titulo()


class Plan:
    """`ctes`, las tablas de WITH a la vista; `fuera`, las consultas que rodean a esta, de dentro afuera."""
    def __init__(self, sesion, ctes=None, fuera=()): self.sesion, self.ctes, self.fuera, self.pistas = sesion, dict(ctes or {}), list(fuera), ()

    def nodo(self, n): return getattr(self, n.que)(n)

    def ext(self, e, d, alias=()):
        """Prepara una expresion: engancha sus subconsultas y busca fuera las columnas que aqui no estan."""
        def f(x):
            if isinstance(x, Subconsulta): return x.con(self, [self.ext(h, d, alias) for h in x.hijos])
            if not isinstance(x, X.Col) or not self.fuera or x.partes[-1] == "*" or x.n.lower() in alias or hay(x, d.schema): return None
            for k, (esq, caja, usa) in enumerate(self.fuera):
                if hay(x, esq):
                    r = Externa(x, esq, caja)
                    for _, _, u in self.fuera[:k + 1]: u.append(r)          # las subconsultas intermedias tambien dependen de ella
                    return r
        return cambiar(e, f)

    # --- WITH, ORDER BY y LIMIT
    def consulta(self, q):
        if q.que != "consulta": return self.nodo(q)
        yo = self
        if q.ctes:
            yo = Plan(self.sesion, self.ctes, self.fuera)
            for c in q.ctes: c.r = yo.consulta(c.q); yo.ctes[c.nombre.lower()] = yo.renombrar(c.r, c.cols)
        if q.cuerpo.que == "select": d = yo.select(q.cuerpo, q.orden)
        else: d = yo.ordenar(yo.nodo(q.cuerpo), q.orden)
        if q.salto is not None: d = d.offset(yo.numero(q.salto, d, "offset"))
        if q.limite is not None: d = d.limit(yo.numero(q.limite, d, "limit"))
        return d

    def numero(self, e, d, que):
        l = e.ligar(d.schema)
        def mal(c, t, s="42K0E"): raise AnalysisException(f"INVALID_LIMIT_LIKE_EXPRESSION.{c}", f'The limit like expression "{e.nombre()}" is invalid. {t}', s)
        if e.cols(): mal("IS_UNFOLDABLE", f"The {que} expression must evaluate to a constant value.")
        if not isinstance(l.t, ENTEROS): mal("DATA_TYPE", f'The {que} expression must be integer type, but got "{l.t.sql}".')
        return l.ev(())

    def renombrar(self, d, cols):
        if cols is None: return d
        if len(cols) != len(d.columns):
            raise AnalysisException("ASSIGNMENT_ARITY_MISMATCH", f"The number of columns or variables assigned or aliased: {len(d.columns)} does not match the number of source expressions: {len(cols)}.", "42802")
        return d._renombrado(cols, True)

    def posicion(self, o, n):
        k = o.e.v
        if not 1 <= k <= n: raise AnalysisException("ORDER_BY_POS_OUT_OF_RANGE", f"ORDER BY position {k} is not in select list (valid range is [1, {n}]).", "42805")
        return k - 1

    def ordenar(self, d, orden):
        """ORDER BY sobre lo que ya ha salido: por nombre, por posicion o por una expresion."""
        if not orden: return d
        n, propias = len(d.columns), d._propias()
        if orden[0].e is None: orden = [X.Orden(c, orden[0].asc) for c in propias]
        ords = []
        for o in orden:
            e = propias[self.posicion(o, n)] if es_posicion(o.e) else self.ext(o.e, d)
            if e.agregada(): no_en_operador("Sort", [con_tabla(a, d.schema) for a in e.agregadas()])
            ords.append(X.Orden(e, o.asc, o.np))
        return d._recuperando([o.e for o in ords], lambda x: x._ordenar(ords))

    # --- conjuntos y valores
    def conjunto(self, n):
        a, b = self.consulta(n.a), self.consulta(n.b)
        if n.op == "union": u = a.union(b); return u if n.todo else (r := u.distinct())._es(u._sobre("dist"))
        return getattr(a, {"intersect": "intersect", "except": "subtract"}[n.op] if not n.todo else n.op + "All")(b)

    def una_fila(self): return self.sesion._base([()], StructType([]), 1, "Scan OneRowRelation")._es(lambda: T.P("una", cols=[]))

    def valores(self, n):
        filas = [self.una_fila()._proyectar([X.Alias(e, f"col{i + 1}") for i, e in enumerate(f)]) for f in n.filas]
        d = filas[0]
        for f in filas[1:]: d = d.union(f)
        return d

    # --- FROM
    def con_alias(self, d, alias, capas=()):
        """`capas`, lo que se ve en el plan: por que nombre se ha llegado a la tabla."""
        esq = StructType(d.schema.fields)
        esq.ids, esq.quals, esq.dobles = d.schema.ids, [alias] * len(esq.fields) if alias else None, d.schema.dobles
        from pyspark.sql._nucleo import DataFrame
        r = DataFrame(d.sparkSession, esq, d._partes, d._stages, d._plan)
        r._pide, r._con_meta, r._mez = d._podar, d._con_meta, d._mez
        mia = self.pistas.get((alias or "").lower()) if self.pistas else None
        r._pista = mia or d._pista
        def log():
            p = T.logico(d)
            for op, n in capas or ([("alias", alias)] if alias else []): p = T.P(op, [p], nombre=n)
            return T.P("pista", [p], que=mia) if mia else p
        return r._igual_que(d)._es(log)

    def tabla(self, r):
        if len(r.partes) == 1 and r.partes[0].lower() in self.ctes: d = self.ctes[r.partes[0].lower()]
        else: return self.con_origen(self.sesion._vista(r.partes), r.partes, r.alias, r.cols)
        return self.renombrar(self.con_alias(d, r.partes[-1], [("cte", r.partes[-1])]), r.cols) if not r.alias else self.con_alias(self.renombrar(d, r.cols), r.alias, [("cte", r.partes[-1]), ("alias", r.alias)])

    def con_origen(self, d, partes, alias=None, cols=None):
        """Una tabla o una vista por su nombre."""
        n = partes[-1]
        capas = [("alias", ".".join(("spark_catalog", *d._nombre)))] if hasattr(d, "_nombre") else [("vista", n), ("alias", n)]
        if not alias: return self.renombrar(self.con_alias(d, n, capas), cols)
        return self.con_alias(self.renombrar(d, cols), alias, [*capas, ("alias", alias)])

    def en_su_dia(self, r):
        """FROM tabla VERSION AS OF 3: la tabla Delta como estaba entonces."""
        from pyspark.sql import _delta
        return self.con_alias(self.renombrar(_delta.en_su_dia(self.sesion, r.partes, r.cuando), r.cols), r.alias or r.partes[-1])

    def sub(self, r): return self.con_alias(self.renombrar(self.consulta(r.q), r.cols), r.alias, [] if r.alias else [("alias", "__auto_generated_subquery_name")])
    def rango(self, r):
        d = self.sesion.range(*r.args)
        return self.con_alias(self.renombrar(d._es(lambda p=d._log: p().con(sin_n=len(r.args) < 4)), r.cols), r.alias)
    def grupo(self, r): return self.con_alias(self.renombrar(self.nodo(r.r), r.cols), r.alias) if r.alias else self.nodo(r.r)

    # --- LATERAL: filas que salen de cada fila de la tabla de la izquierda
    def generador(self, e, n, fuera=False):
        g = copy.copy(e)
        if not isinstance(g, A.Generador):
            c = {"concat_ws": "ConcatWs"}.get(n.lower(), n.title().replace("_", ""))
            raise AnalysisException("UNSUPPORTED_GENERATOR.NOT_GENERATOR", f"The generator is not supported: `{n.lower()}` is expected to be a generator. However, its class is org.apache.spark.sql.catalyst.expressions.{c}, "
                                    "which is not a generator.", "42K0E")
        if fuera and not g.fuera: g.nom += "_outer"
        return g

    def vista_lateral(self, r):
        if isinstance(r.e, A.AbreVariante) or type(r.e).__name__ == "Llamada": raise AnalysisException("ROUTINE_NOT_FOUND", f"The routine `default`.`{r.n}` cannot be found. Verify the spelling and correctness of the schema and catalog.", "42883")
        d = self.nodo(r.r)
        g = self.ext(self.generador(r.e, r.n, r.fuera), d)
        sal = d._proyectar([*d._propias(), X.AliasVarios(g, r.cols) if r.cols else g])
        esq, n = StructType(sal.schema.fields), len(d.columns)
        esq.ids, esq.dobles = sal.schema.ids, sal.schema.dobles
        esq.quals = [*(d.schema.quals or [None] * n)[:n], *[r.tabla] * (len(esq.fields) - n)]
        from pyspark.sql._nucleo import DataFrame
        r = DataFrame(d.sparkSession, esq, sal._partes, d._stages, sal._plan)
        r._pide, r._con_meta, r._mez = sal._podar, d._con_meta, d._mez
        return r._igual_que(sal)

    def generada(self, r):
        """explode(array(1, 2)) AS t(x), en el FROM."""
        from pyspark.sql import _udtf as F
        if isinstance(r.e, F.Llamada): return self.con_alias(self.renombrar(self.llamada(r.e), r.cols), r.alias or r.n)
        u = self.una_fila()
        d = u._proyectar([self.ext(self.generador(r.e, r.n), u)])
        return self.con_alias(self.renombrar(d, r.cols), r.alias)

    def llamada(self, e):
        """Una funcion del alumno que devuelve una tabla."""
        from pyspark.sql import _udtf as F
        def da(a):
            if not isinstance(a, F.TablaSql): return a
            return F.TablaArg(self.nodo(a.nodo))._con(claves=a.claves, orden=a.orden, una=a.una)
        return F.tabla_de(self.sesion, e.u, [da(a) for a in e.args], {k: da(a) for k, a in e.kw.items()})

    def lateral(self, r): return self.nodo(r.r)

    def cruce_lateral(self, r):
        """a, LATERAL b: `b` se calcula una vez por cada fila de `a`, y puede usar sus columnas."""
        from pyspark.sql._nucleo import con_modo
        if r.using or r.natural or r.tipo not in ("inner", "cross", "left"): raise NoSimulado("Ese tipo de JOIN con LATERAL")
        a, caja = self.nodo(r.a), {}
        from pyspark.sql import _udtf as F
        g = r.b.r
        if g.que == "generada" and isinstance(g.e, F.Llamada) and not any(isinstance(x, F.TablaSql) for x in g.e.args):
            cond = (lambda esq: self.ext(r.on, Nodo(schema=esq))) if r.on is not None else None
            d = F.lateral(a, g.e.u, g.e.args, g.e.kw, "left" if r.tipo == "left" else "inner", cond, g.alias or g.n)
            return d if not g.cols else self.con_nombres(d, len(a.columns), g.cols)
        b = Plan(self.sesion, self.ctes, [(a.schema, caja, []), *self.fuera]).nodo(r.b.r)
        izq, nb = r.tipo == "left", len(b.columns)
        esq = StructType([*a.schema.fields[:len(a.columns)], *(StructField(f.name, f.dataType, f.nullable or izq) for f in b.schema)])
        esq.ids = [*a.schema.ids[:len(a.columns)], *b.schema.ids]
        esq.quals = [*(a.schema.quals or [None] * len(a.columns))[:len(a.columns)], *(b.schema.quals or [None] * nb)]
        cond = self.ext(r.on, Nodo(schema=esq)).ligar(esq) if r.on is not None else None

        def filas(p):
            sal = []
            for f in p:
                caja["f"] = f
                f = tuple(f[:len(a.columns)])
                suyas = [f + tuple(x) for q in b._partes() for x in q]
                if cond: suyas = [x for x in suyas if cond.ev(x)]
                sal += suyas or ([f + (None,) * nb] if izq else [])
            return sal
        return a._estrecho(esq, filas, "Generate lateral")

    def con_nombres(self, d, n, cols):
        """Los nombres nuevos, solo para las columnas que vienen de la funcion."""
        for c, f in zip(cols, d.schema.fields[n:]): f.name = c
        return d

    def union(self, r):
        if r.b.que == "lateral": return self.cruce_lateral(r)
        from pyspark.sql import _unir as U
        a, b = self.nodo(r.a), self.nodo(r.b)
        claves = r.using or []
        if r.natural: claves = [n for n in a.columns if n.lower() in map(str.lower, b.columns)]
        cond = r.on
        if cond is not None: cond = self.ext(cond, Nodo(schema=U._juntas(a, b, "inner")))
        return U._unir(a, b, r.tipo, claves, cond)

    # --- SELECT
    def select(self, s, orden=()):
        self.pistas = s.pistas
        d = self.nodo(s.de) if s.de else self.una_fila()
        if s.donde is not None:
            c = self.ext(s.donde, d)
            d = d._recuperando([c], lambda x: x._filtrar(c))
        nombres = {i.n.lower() for i in s.items if isinstance(i, X.Alias)}
        items = [self.ext(e, d, nombres) for e in d._estrellas(s.items)]
        if s.claves is not None or s.teniendo is not None or any(e.agregada() for e in items): return self.agrupada(d, s, items, orden, nombres)
        extra = []
        if s.cualifica is not None:
            extra = [X.Alias(self.ext(s.cualifica, d, nombres), "_cualifica")]
            self.exige_ventana(items, extra)
        r = d._proyectar(items + extra)
        if extra: r = self.cualificar(r, len(items))
        if s.distinto: r = r.distinct()._es(r._sobre("dist"))
        def suya(x):          # SELECT mov, -mov AS mov ... ORDER BY mov: con el nombre repetido manda la columna de la tabla
            if not isinstance(x, X.Col) or len(x.partes) > 1 or [c.lower() for c in r.columns].count(x.n.lower()) < 2: return None
            mias = [k for k, e in enumerate(items) if isinstance(e, X.Col) and e.partes[-1].lower() == x.n.lower()]
            return r._propias()[mias[0]] if len(mias) == 1 else None
        return self.ordenar(r, [X.Orden(o.e and cambiar(o.e, suya), o.asc, o.np) for o in orden])

    def exige_ventana(self, items, extra):
        if not any(e.ventanas() for e in items + extra):
            raise AnalysisException("QUALIFY_REQUIRES_WINDOW_FUNCTION", "The QUALIFY clause requires at least one window function in the current SELECT list or the QUALIFY condition.", "42903")

    def cualificar(self, r, n):
        """QUALIFY: un filtro sobre las ventanas, que se calcula como una columna mas y despues se quita."""
        cs = r._propias()
        return r._filtrar(cs[n])._proyectar(cs[:n])

    def agrupada(self, d, s, items, orden, nombres):
        """GROUP BY. Primero se calculan las claves y todas las agregaciones que aparezcan, donde sea; despues HAVING, y
        por ultimo las expresiones del SELECT y del ORDER BY, que ya solo miran ese resultado."""
        from pyspark.sql._nucleo import Column, GroupedData, Lateral
        from pyspark.sql.window import no_vale_en

        def clave(g):
            if es_posicion(g):
                if not 1 <= g.v <= len(items): raise AnalysisException("GROUP_BY_POS_OUT_OF_RANGE", f"GROUP BY position {g.v} is not in select list (valid range is [1, {len(items)}]).", "42805")
                e, n = items[g.v - 1], g.v
                if e.agregada():
                    t = e.hijos[0].nombre() if isinstance(e, X.Alias) else con_tabla(e, d.schema)
                    raise AnalysisException("GROUP_BY_POS_AGGREGATE", f"GROUP BY {n} refers to an expression {t} AS `{titulo(e, d.schema)}` that contains an aggregate function. Aggregate functions are not allowed "
                                            "in GROUP BY.", "42903")
                g = e
            elif isinstance(g, X.Col) and len(g.partes) == 1 and not hay(g, d.schema):
                g = next((e for e in items if isinstance(e, X.Alias) and e.n.lower() == g.n.lower()), None) or self.ext(g, d)
            else: g = self.ext(g, d)
            g = g.hijos[0] if isinstance(g, X.Alias) else g
            if g.agregada(): raise AnalysisException("GROUP_BY_AGGREGATE", f"Aggregate functions are not allowed in GROUP BY, but found {', '.join(con_tabla(a, d.schema) for a in g.agregadas())}.", "42903")
            no_vale_en(g, "GROUP BY")
            return g
        if s.claves == "todas": pedidas, juegos = [clave(e) for e in items if not e.agregada()], None
        else: pedidas, juegos = [clave(g) for g in s.claves or []], s.juegos and [[clave(g) for g in j] for j in s.juegos]
        from pyspark.sql import _tiempo as Ti
        if Ti.tramos([*pedidas, *items]):          # GROUP BY window(hora, '10 minutes'): la ventana, antes y como una columna mas
            d, todas = Ti.extrae(d, [*pedidas, *items])
            pedidas, items = todas[:len(pedidas)], todas[len(pedidas):]
        faltan = [c for e in [*pedidas, *items] for c in e.cols() if not hay(c, d.schema)]
        for c in faltan:          # la otra copia de la clave de un JOIN ... USING
            try: d = d._con_ocultas([c])
            except AnalysisException: pass
        claves, firmas = [], []
        def puesto(g):
            f = firma(g.ligar(d.schema))
            if f not in firmas: firmas.append(f); claves.append(g)
            return firmas.index(f)
        for g in pedidas: puesto(g)
        if juegos is not None: juegos = [[puesto(g) for g in j] for j in juegos]
        titulos = [titulo(e, d.schema) for e in items]
        largos = [X.Alias(e, t) if isinstance(e, Lateral) else e for e, t in zip(d._laterales(items), titulos)]
        piezas, vistas, mudo = [], {}, GroupedData(d, claves)

        def pieza(a):
            if a.hijos and a.hijos[0].ventanas(): raise AnalysisException("", "It is not allowed to use a window function inside an aggregate function. Please use the inner window function in a sub-query.")
            k = a.nombre() if isinstance(a, X.Agrupado) else firma(a.ligar(d.schema))
            if k not in vistas: vistas[k] = len(piezas); piezas.append(X.Alias(a, f"_agr{len(piezas)}"))
            return X.Col(f"_agr{vistas[k]}", True)

        def rehacer(e, suelta):
            """La expresion en funcion del resultado agrupado. `suelta(columna)` decide que hacer con las que no son clave."""
            def f(x):
                if isinstance(x, Clave) or isinstance(x, X.Col) and x.n.startswith("_agr"): return x          # ya esta hecho
                if isinstance(x, (X.Agr, X.Agrupado)): return pieza(x)
                if not isinstance(x, (X.Lit, Lateral, X.Alias, Subconsulta)) and not x.agregada() and not x.ventanas():
                    try: k = firma(x.ligar(d.schema))
                    except AnalysisException: k = None
                    if k in firmas: return Clave(firmas.index(k))
                    if isinstance(x, X.Col) and len(x.partes) > 1 and x.ident is None:          # window.start, con GROUP BY window(...)
                        base = X.Col(x.partes[0], True)
                        if X._coincide(x.partes[0], d.schema) is not None and (k := firma(base.ligar(d.schema))) in firmas: return functools.reduce(X.Dentro, x.partes[1:], Clave(firmas.index(k)))
                if isinstance(x, X.Col): return suelta(x)
                if x.ventanas() and x is x.ventanas()[-1]:          # la funcion que lleva OVER no agrupa; lo de dentro, si
                    c, g = copy.copy(x), copy.copy(x.hijos[0])
                    g.hijos = tuple(cambiar(h, f) for h in g.hijos)
                    c.hijos = (g, *(cambiar(h, f) for h in x.hijos[1:]))
                    return c
            return cambiar(e, f)

        def fuera_de_grupo(c):
            copy.copy(c)._buscar(d.schema)          # si ni siquiera existe, ese es el error
            if not claves: raise AnalysisException("MISSING_GROUP_BY", "The query does not include a GROUP BY clause. Add GROUP BY or turn it into the window functions using OVER clauses.", "42803")
            c._buscar(d.schema); mudo._sin_agregar(c)

        nuevos = [rehacer(e.hijos[0] if isinstance(e, X.Alias) else e, fuera_de_grupo) for e in largos]
        en_select = len(piezas)

        def del_select(c):
            """En HAVING y ORDER BY, un nombre que no es clave es el de una columna del SELECT."""
            k = [i for i, t in enumerate(titulos) if len(c.partes) == 1 and t.lower() == c.partes[0].lower()]
            if k: return nuevos[k[0]]
            esq = StructType([StructField(t, StringType()) for t in titulos])
            esq.quals = [X._calif(d.schema, firmas_col[0])[0] if (firmas_col := self.columna_de(e, d)) and d.schema.quals else None for e in largos]
            X.no_resuelta(c.partes, esq)
        teniendo = None
        if s.teniendo is not None:
            no_vale_en(s.teniendo, "HAVING")
            teniendo = rehacer(self.ext(s.teniendo, d, {t.lower() for t in titulos}), del_select)
        escondidas = len(piezas) > en_select          # HAVING usa una agregacion que no esta en el SELECT
        cualifica = None
        if s.cualifica is not None:
            q = self.ext(s.cualifica, d, nombres)
            self.exige_ventana(items, [q])
            if malas := [c for c in q.cols() if hay(c, d.schema) and not any(t.lower() == c.partes[-1].lower() for t in titulos)]:
                c = copy.copy(malas[0]); c._buscar(d.schema)
                raise AnalysisException("UNRESOLVED_COLUMN.WITH_SUGGESTION", f"A column, variable, or function parameter with name {'.'.join(X._calif(d.schema, c.i))} cannot be resolved. Did you mean one of the following? ["
                                        + ", ".join(".".join(X._calif(d.schema, k[0])) if (k := self.columna_de(e, d)) else t for e, t in zip(largos, titulos)) + "].", "42703")
            cualifica = rehacer(q, del_select)

        ords, propio = [], not s.distinto and s.cualifica is None
        if orden and orden[0].e is None: orden = [X.Orden(X.Lit(k + 1), orden[0].asc) for k in range(len(items))]
        for o in orden:
            if es_posicion(o.e): ords.append(X.Orden(nuevos[self.posicion(o, len(items))], o.asc, o.np)); continue
            e = self.ext(o.e, d, {t.lower() for t in titulos})
            if e.ventanas(): no_en_operador("Sort", [v.nombre() for v in e.ventanas()])
            def primero_salida(x):
                if isinstance(x, X.Col) and len(x.partes) == 1:
                    k = [i for i, t in enumerate(titulos) if t.lower() == x.partes[0].lower()]
                    if k: return X.Alias(nuevos[k[0]], titulos[k[0]])
                return x if isinstance(x, (X.Agr, X.Agrupado)) else None
            for c in [c for a in e.agregadas() for c in a.cols() if len(c.partes) == 1]:
                if any(t.lower() == c.n.lower() and not isinstance(i, X.Col) for t, i in zip(titulos, items)):          # sum(importe) AS importe ... ORDER BY sum(importe)
                    raise AnalysisException("MISSING_ATTRIBUTES.RESOLVED_ATTRIBUTE_APPEAR_IN_OPERATION", f'Resolved attribute(s) "{c.n}" missing from {", ".join(chr(34) + x + chr(34) for x in d.columns)} in operator !Aggregate. '
                                            f'Attribute(s) with the same name appear in the operation: "{c.n}".\nPlease check if the right attribute(s) are used.', "XX000")
            if propio:
                n = len(piezas)
                r = rehacer(cambiar(e, primero_salida), del_select)
                if escondidas and len(piezas) > n or escondidas and any(isinstance(x, X.Agr) for x in e.arbol()): no_en_operador("Sort", [con_tabla(a, d.schema) for a in e.agregadas()])
                ords.append(X.Orden(r, o.asc, o.np))

        g = GroupedData(d, claves, juegos).agg(*[Column(p) for p in piezas or [X.Alias(X.Lit(1), "_nada")]])
        cols = g._propias()
        def fijar(e): return cambiar(e, lambda x: copy.copy(cols[x.k]) if isinstance(x, Clave) else None)
        def salida(e, t, o):
            e = fijar(e)
            return e if isinstance(e, X.Col) and e.titulo() == t and isinstance(o, X.Col) else X.Alias(e, t)
        agrupado, antes_de = g, None if teniendo is None else fijar(teniendo)
        if teniendo is not None: g = g._filtrar(antes_de)
        def con_plan(r, base):          # lo que en Spark es un solo Aggregate, aqui son varias tablas
            if juegos is None and not any(e.ventanas() for e in fin):
                esq = agrupado.schema
                r._es(lambda: T.agrupada_sql(agrupado, antes_de and antes_de.ligar(esq), [e.ligar(esq) for e in fin], base, [X.Orden(fijar(o.e).ligar(esq), o.asc, o.np) for o in ords], titulos))
            return r
        fin = [salida(e, t, o) for e, t, o in zip(nuevos, titulos, largos)]
        n = len(fin)
        if cualifica is not None: return self.ordenar(self.cualificar(g._proyectar([*fin, X.Alias(fijar(cualifica), "_cualifica")]), n), orden)
        if s.distinto: return self.ordenar(g._proyectar(fin).distinct(), orden)
        if not ords: r = g._proyectar(fin); return con_plan(r, r)
        r = g._proyectar([*fin, *(X.Alias(fijar(o.e), f"_ord{i}") for i, o in enumerate(ords))])
        mias = r._propias()
        r = r._ordenar([X.Orden(c, o.asc, o.np) for c, o in zip(mias[n:], ords)])
        r = r._proyectar(mias[:n])
        return con_plan(r, r)

    def columna_de(self, e, d):
        """[posicion] si la expresion es una columna suelta de la tabla."""
        if not isinstance(e, X.Col) or not hay(e, d.schema): return []
        c = copy.copy(e); c._buscar(d.schema)
        return [c.i]


class Clave(X.Expr):
    """Hueco para una clave del GROUP BY, hasta que exista la tabla agrupada."""
    def __init__(self, k): self.k = k
    def nombre(self): return f"clave{self.k}"
    def tipo(self, esq): raise AnalysisException("", "La clave no se conoce hasta agrupar")


def es_posicion(e): return isinstance(e, X.Lit) and type(e.v) is int


# ---------------------------------------------------------------- Lo que ve el alumno: spark.sql, vistas y catalogo
def _cita(partes): return ".".join(f"`{p}`" for p in partes)


def no_esta(partes, sesion=None):
    raise AnalysisException("TABLE_OR_VIEW_NOT_FOUND", f"The table or view {_cita(partes)} cannot be found. Verify the spelling and correctness of the schema and catalog.\n"
                            f"Search path: [`system`.`builtin`, `system`.`session`, `spark_catalog`.`{sesion._bd if sesion else 'default'}`].\n"
                            "If you did not qualify the name with a schema, verify the current_schema() output, or qualify the name with the correct schema and catalog.\n"
                            "To tolerate the error on drop use DROP VIEW IF EXISTS or DROP TABLE IF EXISTS.", "42P01")


def guardar_vista(sesion, d, nombre, cambia, glob):
    import re
    partes = X._partir(nombre)
    if not re.fullmatch(r"(\w+|`[^`]+`)(\.(\w+|`[^`]+`))*", nombre, re.A): raise AnalysisException("", f"Invalid view name: {nombre}.")
    if len(partes) > 1:
        raise AnalysisException("TEMP_VIEW_NAME_TOO_MANY_NAME_PARTS", f"CREATE TEMPORARY VIEW or the corresponding Dataset APIs only accept single-part view names, but got: {nombre}.", "428EK")
    vistas = sesion._globales if glob else sesion._vistas
    if not cambia and partes[0].lower() in vistas:
        raise AnalysisException("TEMP_TABLE_OR_VIEW_ALREADY_EXISTS", f"Cannot create the temporary view {_cita((['global_temp'] if glob else []) + partes)} because it already exists.\n"
                                "Choose a different name, drop or replace the existing view.", "42P07")
    from pyspark.sql import _memoria
    k, nueva = partes[0].lower(), Plan(sesion).con_alias(d, None)
    _memoria.quita_vista(vistas.get(k), nueva)
    vistas[k] = nueva


class _Formato(string.Formatter):
    """spark.sql("... {t} ...", t=df): cada hueco se cambia por el nombre de una vista, el de una columna o un literal."""
    def __init__(self, sesion): self.sesion, self.vistas = sesion, []

    def get_field(self, campo, args, kwargs):
        v, primero = super().get_field(campo, args, kwargs)
        return self.texto(v, campo), primero

    def texto(self, v, campo):
        from pyspark.sql._nucleo import Column, DataFrame
        if isinstance(v, Column):
            if not isinstance(v._e, X.Col):
                raise PySparkValueError("VALUE_NOT_PLAIN_COLUMN_REFERENCE", f"Value `{v!r}` in `{campo}` should be a plain column reference such as `df.col` or `col('column')`.")
            return _cita(v._e.partes)
        if isinstance(v, DataFrame):
            n = next((n for d, n in self.vistas if d is v), None)
            if n is None:
                n = f"_pyspark_{uuid.uuid4().hex}"
                self.vistas.append((v, n)); guardar_vista(self.sesion, v, n, True, False)
            return n
        if isinstance(v, str): return "'" + v.replace("\\", "\\\\").replace("'", "\\'") + "'"
        return v


def _con_delta(sesion, consulta):
    """¿Nombra la consulta alguna tabla Delta?"""
    nombres = {tuple(p.strip("`").lower() for p in n.split(".")) for n in re.findall(r"[\w`]+(?:\.[\w`]+)*", consulta)}
    return any((n[-2:] if len(n) > 1 else (sesion._bd.lower(), *n)) == k for k, t in sesion._alm.tablas.items() if getattr(t, "diario", None) for n in nombres) or "delta.`" in consulta


def sql(sesion, consulta, args=None, **kwargs):
    from pyspark.sql._nucleo import Registro
    sesion._viva()
    if not isinstance(consulta, str): raise PySparkTypeError("NOT_STR", f"Argument `sqlQuery` should be a str, got {type(consulta).__name__}.")
    if args is not None and not isinstance(args, (dict, list)): raise PySparkTypeError("INVALID_TYPE", f"Argument `args` should not be a {type(args).__name__}.")
    fmt, antes = _Formato(sesion), Registro.transformaciones
    try:
        if kwargs: consulta = fmt.format(consulta, **kwargs)
        if args and _con_delta(sesion, consulta): args = type(args)()          # Delta 4.5 pierde los parámetros por el camino
        n = Lector(consulta, args).sentencia()
        r = ejecutar(sesion, n)
        con_texto(r, n)
        Registro.transformaciones = antes + 1
        return r
    finally:
        for _, n in fmt.vistas: sesion._vistas.pop(n, None)


def con_texto(r, n):
    """Deja apuntado el arbol de la consulta tal como se escribio, para explain(True)."""
    if n.que in ("consulta", "select", "conjunto"): r._crudo = lambda: T.sin_resolver(n, T._nums(r))
    return r


def ejecutar(sesion, n):
    def tabla(filas=(), cols=()): return sesion._base(list(filas), StructType([StructField(c, t, x) for c, t, x in cols]), 1, "LocalTableScan")
    if n.que == "crear":
        guardar_vista(sesion, Plan(sesion).renombrar(Plan(sesion).consulta(n.q), n.cols), f"`{n.nombre}`", n.cambia, n.glob)
        return tabla()
    if hasattr(_catalogo.Ordenes, n.que):
        r = getattr(_catalogo.Ordenes(sesion), n.que)(n)
        return r if hasattr(r, "schema") else tabla(*r or ())
    return Plan(sesion).consulta(n)
