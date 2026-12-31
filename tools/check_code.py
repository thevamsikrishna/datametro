"""Checks that Python and JSON code in lessons parses. python tools/check_code.py ."""
import re,json,ast,glob,sys,os,warnings
warnings.simplefilter('ignore')
os.chdir(sys.argv[1]); n={'python':0,'json':0}; bad=[]
def py(s,w):
    n['python']+=1
    try: compile(s,'x','exec',ast.PyCF_ALLOW_TOP_LEVEL_AWAIT)
    except SyntaxError as e:
        if not re.search(r'^\s*(%|!|>>> |\$ )',s,re.M): bad.append((w,'python',e.lineno,e.msg,(e.text or '').strip()[:80]))
for f in sorted(glob.glob('content/*/*.md')):
    t=open(f,encoding='utf8').read()
    for m in re.finditer(r'^(`{3,})([\w-]*)[^\n]*\n([\s\S]*?)^\1[ \t]*$',t,re.M):
        l,s=m[2].lower(),m[3]; w=f"{f[8:]}:{t[:m.start()].count(chr(10))+1}"
        if l in('python','py','pyspark'): py(s,w)
        elif l=='json':
            n['json']+=1
            try: json.loads(s)
            except Exception as e: bad.append((w,'json',str(e)[:80]))
        elif l=='exercise':
            d=json.loads(s)
            if d.get('lang') in('python','py','pyspark'): py(d['solution'],w+' solution')
print(n,len(bad),'problems'); [print(*b,sep=' | ') for b in bad]
