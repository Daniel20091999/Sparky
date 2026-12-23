"""Transcriptor aparte: recibe la ruta de un .npy (16 kHz) por línea y devuelve [[palabra, segundo]...] en JSON."""
import json, re, sys
import numpy as np
from faster_whisper import WhisperModel
m = WhisperModel("small", device="cpu", compute_type="int8", cpu_threads=4)
cifras = [i for i in range(50257) if re.search(r"\d", m.hf_tokenizer.decode([i]))]
print("listo", flush=True)
for r in sys.stdin:
    s, _ = m.transcribe(np.load(r.strip()), language="es", word_timestamps=True, suppress_tokens=[-1, *cifras], condition_on_previous_text=False)
    print(json.dumps([[p.word, p.start] for z in s for p in z.words]), flush=True)
