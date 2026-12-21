import { autocompletion, closeBrackets, closeBracketsKeymap, completionKeymap } from "@codemirror/autocomplete";
import { defaultKeymap, history, historyKeymap, indentWithTab } from "@codemirror/commands";
import { python } from "@codemirror/lang-python";
import { HighlightStyle, bracketMatching, indentUnit, syntaxHighlighting } from "@codemirror/language";
import { EditorState } from "@codemirror/state";
import { EditorView, highlightActiveLine, keymap, lineNumbers } from "@codemirror/view";
import { tags as t } from "@lezer/highlight";
import { useEffect, useRef } from "react";

const colores = syntaxHighlighting(HighlightStyle.define([
  { tag: [t.keyword, t.bool, t.null, t.operatorKeyword], color: "#ff8a4c" },
  { tag: [t.string, t.special(t.string)], color: "#a9c78f" },
  { tag: t.number, color: "#e6c07a" },
  { tag: t.comment, color: "#918b81", fontStyle: "italic" },
  { tag: [t.function(t.variableName), t.function(t.propertyName)], color: "#8fb8d2" },
]));

export function Editor({ valor, alCambiar, alEjecutar }: { valor: string; alCambiar: (v: string) => void; alEjecutar: () => void }) {
  const caja = useRef<HTMLDivElement>(null), vista = useRef<EditorView>(null);
  const fn = useRef({ alCambiar, alEjecutar });
  fn.current = { alCambiar, alEjecutar };
  useEffect(() => {
    const v = new EditorView({
      parent: caja.current!,
      state: EditorState.create({
        doc: valor,
        extensions: [
          keymap.of([{ key: "Mod-Enter", run: () => (fn.current.alEjecutar(), true) }, ...closeBracketsKeymap, ...defaultKeymap, ...historyKeymap, ...completionKeymap, indentWithTab]),
          lineNumbers(), history(), bracketMatching(), closeBrackets(), autocompletion(), highlightActiveLine(), indentUnit.of("    "), python(), colores,
          EditorView.contentAttributes.of({ "aria-label": "Editor de código. Pulsa Escape y después Tabulador para salir." }),
          EditorView.updateListener.of((u) => { if (u.docChanged) fn.current.alCambiar(u.state.doc.toString()); }),
        ],
      }),
    });
    vista.current = v;
    document.fonts.ready.then(() => v.requestMeasure());   // las alturas cambian al llegar la fuente
    return () => v.destroy();
  }, []);
  useEffect(() => {
    const v = vista.current!;
    if (v.state.doc.toString() !== valor) v.dispatch({ changes: { from: 0, to: v.state.doc.length, insert: valor } });
  }, [valor]);
  return <div className="editor" ref={caja} />;
}
