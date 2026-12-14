# NSFW-Bildgenerierung auf gpuhost — Workflows

Stand: 2026-09-20. Alle Workflows wurden auf `gpuhost` gegen die dort
installierte ComfyUI-Version durchlaufen, bevor sie hier abgelegt wurden.
Gebaut werden sie nicht von Hand, sondern aus einem Generator gegen
`/object_info` der tatsächlich installierten Node-Versionen — deshalb
passen Eingangsnamen und Aufzählungswerte garantiert zum System.

## Wo liegt was

| | Pfad |
| :--- | :--- |
| Workflows (im UI ladbar) | `C:\Users\webma\ComfyUI\user\default\workflows\nsfw\` |
| Workflows (API-JSON) | `C:\Users\webma\wf_api\` |
| dieselben als Proxy-Presets | `llmproxy`-Repo → `config/comfy_presets/` |
| Ausgabebilder | `C:\Users\webma\ComfyUI\output\nsfw\<Datum>\` |
| CivitAI-Token | Maschinen-Umgebungsvariable `CIVITAI_TOKEN` |
| Nachinstallieren | `gpuhost-pull-comfyui-models.yml` über LabControl |
| LoRA-Training | `gpuhost-onetrainer.yml`, Daten unter `C:\Users\webma\lora-training\` |

## Die Workflows

| Datei | Zweck | Dauer¹ |
| :--- | :--- | ---: |
| `01_pony_basis` | Pony V6 XL, 832×1216, ein Sampler-Durchlauf. Zum Prompts-Ausprobieren. | 16 s |
| `02_pony_hires_detailer` | **Arbeitspferd.** Basis → 4×-Upscale → auf 1,5× zurück → Hires-Pass (denoise 0,40) → Face- → Hand-Detailer. 1248×1824. | 36 s |
| `02b/02c/02d` | dieselbe Kette mit Illustrious / bigASP / RealVisXL | 32–44 s |
| `03_chroma_basis` | Chroma1-HD, echte Negativprompts, CFG 4,0, ganze Sätze statt Tags | 84 s |
| `04_controlnet_pose` | DWPose → ControlNet Union → Pony → FaceDetailer | 24 s |
| `05_ipadapter_charakter` | IPAdapter PLUS FACE + RealVisXL → FaceDetailer | 28 s |
| `06_pony_lora_stack` | wie 02, davor fünf LoRAs (Haut, Amateur-Blitz, Detail, Licht, Körper) | 48 s |
| `07_pony_schnell` | Hyper-SD 8 Schritte statt 30 — zum Prompt-Suchen | 20 s |
| `08_wan_i2v_video` | Standbild → Wan 2.2 I2V (zwei Experten) → RIFE → MP4 | ~140 s |
| `09_inpaint_fooocus` | Maske malen → LaMa-Vorfüllung → Fooocus-Patch → Farbangleich | — |
| `10_ultimate_upscale` | gekachelt 2×, sprengt die 12-GB-Grenze nicht | 104 s |
| `11_multi_detailer` | sieben Detailer-Durchgänge: Gesicht, Augen, Hände, Brust, Brustwarzen, Genital, Füße | 52 s |
| `12_regional_zwei_figuren` | zwei Figuren mit getrennten Merkmalen über Bildbereiche | 28 s |
| `13_qualitaetsstapel` | FreeU + PAG + Deep Shrink, 1216×1664 nativ, CFG nur 5,5 | — |
| `14_outpainting` | Bild über den Rand hinaus erweitern | — |
| `15_acestep_musik` | ACE-Step: 45 s Musik als MP3 | — |
| `16_wan_first_last_frame` | Anfangs- **und** Endbild vorgeben, Wan füllt dazwischen | — |
| `17_qwen_image_edit` | „ändere X zu Y" per Anweisung statt Maske, Qwen-Image-Edit 2509 | 265 s |
| `17b_qwen_image_edit_lightning` | wie 17 mit Lightning-LoRA: 8 Schritte, CFG 1 (kein Negativprompt wirksam) | — |
| `18_qwen_image_t2i` | Qwen-Image 2512, stark bei Text im Bild | 148 s |
| `18b_qwen_image_t2i_lightning` | wie 18 mit Lightning-LoRA: 8 Schritte, CFG 1 | — |
| `19_noobai_hires_detailer` | wie 02 mit NoobAI-XL v1.1 (epsilon) | 44 s |
| `19b_noobai_vpred_hires_detailer` | dasselbe mit der Vpred-Variante — **ohne** ZSNR, siehe Warnung unten | 36 s |
| `20_prompt_qwen_pony` | **Prompt schreibt das Sprachmodell.** Bildidee in einem Satz → Qwen 9B → Booru-Tags → Pony-Kette | 48 s |
| `21_prompt_qwen_realvisxl` | dasselbe für Fotos: Qwen schreibt eine Fotobeschreibung → RealVisXL | 56 s |
| `22_prompt_qwen_noobai` | dasselbe für NoobAI v1.1 | 68 s |

¹ RTX 3080, inklusive Modell-Ladezeit beim ersten Lauf.

## Prompt-Konventionen je Modellfamilie

Die Familien wollen unterschiedlich angesprochen werden; die Workflows
bringen das jeweils Passende mit.

- **Pony V6 XL**: Qualitätstags vorne — `score_9, score_8_up, score_7_up, …`,
  negativ `score_6, score_5, score_4` + `embedding:zPDXL3`.
- **Illustrious / NoobAI**: Booru-Konvention — `masterpiece, best quality,
  very aesthetic, absurdres`. Kein `score_*`, das schadet hier.
- **bigASP / RealVisXL**: natürliche Fotobeschreibung, negativ mit
  `embedding:negativeXL_D` und `embedding:unaestheticXL_bp5`.
- **Chroma**: ganze Sätze, keine Tag-Listen, CFG 4,0.

## Prompts vom Sprachmodell schreiben lassen

`20`, `21` und `22` nehmen dir das Tippen ab: Du schreibst **eine Zeile**
in normaler Sprache, `qwen3.5-9b-uncensored:q6_k` macht daraus den
fertigen Prompt.

**Wo du es eingibst:** im Knoten mit dem Titel
*„<<< HIER die Bildidee eintippen"* (`OllamaGenerateV2`), in das Feld
`prompt`. Das Feld `system` darüber enthält die Regeln und bleibt in der
Regel unangetastet. Der Knoten *„fertiger Prompt"* zeigt nach dem Lauf,
was tatsächlich im Bild gelandet ist.

Die Qualitätstags der jeweiligen Familie (`score_9, …` bzw.
`masterpiece, …`) hängt ein `StringConcatenate` fest davor. Dem
Sprachmodell wird das ausdrücklich **verboten** — es vergisst sie sonst
oder erfindet eigene Varianten. Beispiel aus einem echten Lauf, Eingabe
war „a woman lying on her back on rumpled bedsheets in the late
afternoon, seen from above":

```
score_9, score_8_up, score_7_up, source_photo, 1girl, solo, lying down,
supine pose, ruffled bed sheets, tangled bedding, bare legs, soft shadows,
volumetric lighting, golden hour sunlight, dust motes dancing in light,
high angle shot, top-down view, shallow depth of field, parted lips,
messy hair on pillow, silk duvet cover, warm color palette
```

> [!IMPORTANT]
> **`keep_alive` muss auf 0 stehen.** Das Modell belegt 9,8 GB der 12 GB;
> bei `keep_alive = 0` gibt Ollama sie sofort nach der Inferenz wieder
> frei, sonst behält es sie (Voreinstellung sind 5 Minuten, `-1` wäre
> dauerhaft) und nimmt ComfyUI den Platz zum Sampeln. Gemessen: mit
> geladenem Sprachmodell waren 11 898 von 12 288 MiB belegt.

> [!NOTE]
> **Die Modell-Auswahlliste im Knoten ist im gespeicherten Workflow leer
> — das ist normal.** `comfyui-ollama` deklariert sie als leer und lässt
> sie den Browser über einen eigenen Endpunkt (`/ollama/get_models`)
> nachladen, sobald der Knoten auf der Leinwand liegt und Ollama
> erreichbar ist. `/object_info` zeigt sie deshalb immer leer. Im
> API-Format steht der Modellname einfach als Text drin.

## Vier Fallen bei den Modellen

> [!WARNING]
> **v-prediction-Checkpoints — und ZSNR je Modell einzeln prüfen.**
> `bigASP_v25` und `noobaiXL_vpred_v10` bringen keine
> `modelspec`-Metadaten mit. ComfyUI lädt sie daher als gewöhnliche
> epsilon-Modelle, und das Ergebnis ist ausgewaschener Matsch. Beide
> brauchen ein `ModelSamplingDiscrete` mit `sampling = v_prediction`
> zwischen Checkpoint und **allen** Modellverbrauchern — beide KSampler
> *und* beide Detailer — sowie CFG 4,0 statt 7,0.
>
> Beim Schalter `zsnr` verhalten sich die beiden aber **gegensätzlich**,
> und das lässt sich nicht aus dem Modell ableiten, nur messen
> (volle Kette, gleicher Seed, jede Variante einzeln gefahren):
>
> | | bigASP | NoobAI-Vpred |
> | :--- | ---: | ---: |
> | ohne `ModelSamplingDiscrete` | 1,38 | — |
> | `v_prediction` + `zsnr` | **17,12** | 1,19 |
> | `v_prediction` allein | — | **4,31** |
>
> bigASP braucht `zsnr = true`, NoobAI-Vpred `zsnr = false` — mit ZSNR
> kommt dort ein praktisch schwarzes Bild heraus (Median 6 von 255).
> Ein `RescaleCFG` hilft bei keinem von beiden; bei NoobAI verschlechtert
> es das Ergebnis von 4,31 auf 1,85. Bei jedem weiteren CivitAI-Checkpoint
> mit matschigem Ergebnis also zuerst v-prediction testen und `zsnr`
> danach **beide Wege** durchprobieren.

> [!WARNING]
> **SageAttention macht Qwen-Image komplett schwarz.** ComfyUI läuft hier
> global mit `--use-sage-attention`; Wan und FLUX profitieren davon
> deutlich. Qwen-Image und Qwen-Image-Edit liefern damit aber ein
> vollständig schwarzes Bild — mean 0, stddev 0, Extrema 0–0 — und zwar
> **ohne Fehler und ohne Warnung im Log**. Anders als beim ControlNet,
> wo ComfyUI den Rückfall auf PyTorch protokolliert, bleibt es hier
> still; die Datei entsteht, sie ist nur leer. Deshalb hängt in `17_` und
> `18_` ein `ModelAttentionBackend` mit `attention = pytorch attention`
> direkt hinter dem `UnetLoaderGGUF`. Das kostet nichts: gemessen
> 11,6 s/it mit und ohne Sage, und das Ergebnis ist bitgleich mit einem
> Start ohne das Flag (mean 129,0/120,7/106,9 bei gleichem Seed).
> Ein Workflow, der einen Qwen-Unet lädt, braucht diesen Knoten — und
> ein neuer Workflow, dessen Bild verdächtig dunkel wirkt, sollte als
> Erstes über mean und stddev geprüft werden statt per Augenschein.

> [!WARNING]
> **LoRAs wirken nur auf ihrer eigenen Basisfamilie.** Deshalb liegen sie
> in `models\loras\{pony,illustrious,sdxl,speed}\`. Eine Pony-LoRA auf
> Illustrious angewandt erzeugt Matsch, ohne dass eine Fehlermeldung
> käme. Die 18 LoRAs direkt in `models\loras\` sind Altbestand für
> `stresserbse` und die Comic-Generatoren und wurden bewusst **nicht**
> verschoben — die referenzieren sie als blanken Dateinamen in ihrem
> API-JSON, ein Verschieben würde diese Clients still brechen.

Die Beschleunigungs-LoRAs unter `loras\speed\` gelten dagegen für die
ganze SDXL-Familie, also auch für Pony und Illustrious.

## Die Detailer-Kette

Der größte Qualitätssprung bei Ganzkörperbildern kommt nicht vom
Checkpoint, sondern vom `FaceDetailer`: Er schneidet die erkannte Region
heraus, rendert sie einzeln in voller Auflösung neu und setzt sie zurück.
Ohne das sind Gesichter bei 832×1216 im Ganzkörperbild Matsch — und
dasselbe gilt für jede andere Region, die klein im Bild liegt.

`02*` nutzt Gesicht und Hände, `11_multi_detailer` die volle Kette über
sieben Regionen. Insgesamt stehen 30 Detektoren bereit
(`models\ultralytics\{bbox,segm}\`).

Hände und kleine Regionen vertragen weniger `denoise` als Gesichter —
sonst erfindet das Modell Finger dazu. SAM-Masken lohnen beim Gesicht,
schneiden bei kleinen Regionen aber eher zu knapp.

## Stellschrauben

| Wenn … | dann … |
| :--- | :--- |
| Hires-Pass verändert das Bild zu stark | `denoise` im zweiten KSampler 0,40 → 0,30 |
| Gesicht sieht „aufgeklebt" aus | `denoise` im FaceDetailer 0,45 → 0,35 |
| Region wird nicht erkannt | `bbox_threshold` 0,50 → 0,35 |
| Hände bleiben kaputt | `bbox_crop_factor` beim Hand-Detailer auf 3,0 |
| VRAM reicht nicht | `ImageScale` 1248×1824 → 1024×1536, oder `10_ultimate_upscale` nehmen |
| Neuer Checkpoint liefert Matsch | `ModelSamplingDiscrete` mit `v_prediction` + `zsnr`, CFG 4,0 |
| Pose wird zu sklavisch kopiert | ControlNet `strength` 0,80 → 0,60, `end_percent` 0,7 |
| Referenzgesicht dominiert | IPAdapter `weight` 0,75 → 0,55, `end_at` 0,7 |
| LoRA tut nichts | Trigger im Prompt? Passt die Basisfamilie? |
| A1111-Syntax `<lora:name:1>` im Prompt | funktioniert in ComfyUI **nicht** — dafür ist der `LoraLoader` da |

## Auslösen über den Proxy

Statt den Graphen mitzuschicken:

```
POST https://worker…:18189/preset
{"preset": "02_pony_hires_detailer", "prompt": "…", "seed": 123}
GET  https://worker…:18189/presets     → Liste
```

Details in `llmproxy/config/comfy_presets/README.md`.

## Betriebshinweise

- ComfyUI läuft **on demand** über den gpu-agent (Scheduled Task
  `StartComfyUI`) und wird nach 600 s Leerlauf vom llmproxy beendet.
  Braucht einen angemeldeten Benutzer auf `gpuhost`.
- Solange ComfyUI läuft, setzt der Proxy einen Auto-Lock auf Ollama;
  lokale LLM-Anfragen bekommen `503`. **Folge:** die Ollama-Knoten
  (`OllamaGenerate` & Co.) für Prompt-Erweiterung können ihre Modellliste
  nicht laden, solange ComfyUI die GPU hält. Prompt vorher erzeugen oder
  eine Lock-Ausnahme einrichten.
- Der gpu-agent fährt automatisch das Drossel-Profil, sobald ComfyUI
  läuft: 300 W, 1800 MHz, plus Lüfterkurve. Für lange Batches gibt es
  zusätzlich `comfy-thermal-guard.py` (senkt das Power-Limit stufenweise
  ab 76 °C und gibt es beim Abkühlen wieder frei).
- Bei ControlNet meldet ComfyUI
  `Error running sage attention: headdim should be in [64, 96, 128]` und
  fällt auf PyTorch-Attention zurück. Harmlos.
- `RIFE VFI` lädt sein Gewichtemodell beim ersten Lauf selbst nach.

> [!CAUTION]
> **Qualitätsvergleiche nur mit leerer Warteschlange.** Derselbe Workflow
> liefert unterschiedliche Bilder, je nachdem was vor ihm in derselben
> Warteschlange lief. Nachgewiesen: `02c_bigasp` allein gefahren ergibt
> Kantenanteil 17,12, als vierter Eintrag eines Achter-Stapels 3,77 — bei
> identischem Graphen und identischem Seed, der Unterschied ist nur die
> Position in der Schlange. Vermutlich das Zusammenspiel aus
> `--reserve-vram 0.6` auf 12 GB und `--fast fp16_accumulation`: je nach
> dem, was noch im VRAM liegt, lagert ComfyUI anders aus und rechnet
> numerisch anders. Reproduzierbar ist es trotzdem — gleiche Reihenfolge,
> gleiches Ergebnis.
>
> Für Funktionstests („läuft der Workflow durch") ist das egal, für jeden
> Vergleich zweier Einstellungen nicht. Ein ganzer Satz Messungen war
> dadurch schon wertlos. Also: eine Variante pro Lauf, Warteschlange
> vorher leer.

## Fallen beim Nachinstallieren

Alle auf `gpuhost` bestätigt und im Playbook umgangen:

1. **pip bricht mit `WinError 448` ab** („untrusted mount point"), solange
   `…\AppData\Local\Programs\Cua\cua-driver\bin` in `PATH` steht. Vorher
   auf `venv\Scripts;system32;Windows;Git\cmd` reduzieren.
2. **pip bricht mit `WinError 5` auf `cv2.pyd` ab**, wenn ComfyUI läuft.
   Erst beenden lassen.
3. **CivitAI-URLs zwingend mit `${ver}` bauen.** `?` ist ein erlaubtes
   Zeichen in unumklammerten PowerShell-Variablennamen, `"$ver?token="`
   wird also als Variable `ver?token` gelesen. Die Version-ID verschwindet,
   CivitAI antwortet mit HTTP **200** und einem JSON-Fehlerkörper — der
   Download „gelingt" mit 85 Byte. Größenprüfung ist die einzige
   verlässliche Absicherung.
4. **`2>&1` in eine Variable + `ErrorActionPreference = 'Stop'`** bricht an
   nativem stderr ab. Impact-Pack baut `SAM-2` per git, git schreibt
   Fortschritt auf stderr. Capture mit `Continue` fahren und über
   `$LASTEXITCODE` bewerten.
5. **CivitAI „Early Access"**: kostenpflichtige Modelle liefern HTTP 200
   mit `{"error":"Early Access"}`. Nicht ladbar, Eintrag entfernen.
6. **`urllib` bekommt 403** von der CivitAI-API — deren Standard-User-Agent
   wird geblockt. `User-Agent: curl/8.5.0` setzen.

## Neue LoRAs finden

`homelab/gpuhost/civitai-lora-suche.py` — sucht je Thema und Basisfamilie,
filtert LoRAs auf reale Personen und Franchise-Figuren heraus und kann
den fertigen Manifest-Block fürs Playbook ausgeben:

```bash
./civitai-lora-suche.py --thema "latex" --thema "public sex"
./civitai-lora-suche.py --thema pegging --manifest >> block.yml
```

Der Relevanzfilter ist kein Luxus: die Volltextsuche lieferte auf
`ssbbw` ein Sailor-Moon-Kostüm und auf `midget` einen Daihatsu Midget —
ein Auto.
