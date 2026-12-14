import json,glob,sys
R="/usr/share/ollama/.ollama/models"; B="/home/user/llama-spike/bin"
SRV=f"{B}/llama-b12470/llama-server"
EMB={"bge-m3:latest","nomic-embed-text:latest"}
only=set(sys.argv[1:])
o=["healthCheckTimeout: 300","logLevel: info","models:"]
for m in sorted(glob.glob(R+"/manifests/registry.ollama.ai/library/*/*")):
    name=m.split("library/")[1].replace("/",":")
    if only and name not in only: continue
    d=json.load(open(m)); L={l["mediaType"].rsplit(".",1)[-1]:l["digest"].replace(":","-") for l in d["layers"]}
    p=json.load(open(R+"/blobs/"+L["params"])) if "params" in L else {}
    cmd=f"{SRV} --host 127.0.0.1 --port ${{PORT}} -m {R}/blobs/{L['model']} -fa on -np 1 --alias {name}"
    if name in EMB: cmd+=f" --embeddings -c {p.get('num_ctx',8192)} -ub 2048"
    else: cmd+=f" -c {p.get('num_ctx',16384)} -ctk q8_0 -ctv q8_0"
    if "projector" in L: cmd+=f" --mmproj {R}/blobs/{L['projector']}"
    for k,f in (("temperature","--temp"),("top_k","--top-k"),("top_p","--top-p"),("min_p","--min-p"),("presence_penalty","--presence-penalty"),("repeat_penalty","--repeat-penalty")):
        if k in p: cmd+=f" {f} {p[k]}"
    o+=[f'  "{name}":',f"    cmd: {cmd}","    ttl: 0"]
print("\n".join(o))
