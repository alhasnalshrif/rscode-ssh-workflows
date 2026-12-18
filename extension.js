const vscode = require('vscode');
const fs = require('fs');
const os = require('os');
const path = require('path');
const crypto = require('crypto');
const { Duplex } = require('stream');
const { execFile, spawn } = require('child_process');
const { Client } = require('ssh2');
const { promisify } = require('util');
const exec = promisify(execFile);
let context, status;
const clients = new Map();
const snapshots = new Map();
const interruptedSaves = new Map();
const unfinishedUploads = new Map();
const activeSaves = new Set();
let suspended = false;
const remoteFolder = () => vscode.workspace.workspaceFolders?.find(folder => folder.uri.scheme === 'ssh-workflows');
const shellQuote = value => "'" + value.replaceAll("'", "'\\''") + "'";
const commitScript = fs.readFileSync(path.join(__dirname, 'commit-save.py'));
const { pipeline } = require('stream/promises');
const terminals = new Map();
const watchEntries = new Map();
const changes = new vscode.EventEmitter();
const keyOf = u => `${u.authority}:${u.path}`;
const hashOf = b => crypto.createHash('sha256').update(b).digest('hex');
const settings = () => vscode.workspace.getConfiguration?.('sshWorkflows');
const setting = (key, fallback, host) => {const overrides=settings()?.get('hostOverrides',{});return (host&&overrides?.[host]?.[key]) ?? settings()?.get(key, fallback) ?? fallback;};
function setStatus(label, tooltip) { if(status){status.text=label;status.tooltip=tooltip||'SSH Workflows';} }
async function remoteBytes(sftp, file, limit = 16 * 1024 * 1024) {
 const chunks = [];
 let size = 0;
 for await (const chunk of sftp.createReadStream(file)) {
  size += chunk.length;
  if (size > limit) throw Error('File exceeds the 16 MiB editor limit.');
  chunks.push(chunk);
 }
 return Buffer.concat(chunks);
}
async function remoteHash(sftp, file) {
 const hash = crypto.createHash('sha256');
 for await (const chunk of sftp.createReadStream(file)) hash.update(chunk);
 return hash.digest('hex');
}
async function commitSave(client, args) {
 const command = ['python3', '-I', '-', ...args.map(shellQuote)].join(' ');
 const channel = await call(client, 'exec', command);
 return new Promise((resolve, reject) => {
  let error = '';
  channel.stderr.on('data', chunk => { if(error.length < 4096) error += chunk; });
  channel.resume();
  channel.once('error', reject);
  channel.once('close', code => {
   if(code === 0) resolve();
   else reject(Error(error.trim() || 'Could not confirm whether the server committed the save.'));
  });
  channel.end(commitScript);
 });
}
function assertWritable(uri) {
 if (setting('readOnly', false, uri.authority)) throw vscode.FileSystemError.NoPermissions(uri);
}

const expand = p => p.replace(/^~(?=\/|$)/, os.homedir());
async function hosts() {
 const seen = new Set(), found = new Set();
 async function read(file) {
  file = expand(file); if (seen.has(file)) return; seen.add(file);
  let text; try { text = await fs.promises.readFile(file,'utf8'); } catch { return; }
  for (const line of text.split(/\r?\n/)) {
   const m = line.match(/^\s*(Host|Include)\s+(.+?)\s*(?:#.*)?$/i); if (!m) continue;
   for (const item of m[2].split(/\s+/)) {
    if (m[1].toLowerCase()==='host') { if (!/[*!?]/.test(item) && /^[\w.:-]+$/.test(item)) found.add(item); }
    else {const target=path.isAbsolute(expand(item))?expand(item):path.join(os.homedir(),'.ssh',item);if(!/[?*\[]/.test(target))await read(target);else{const base=path.basename(target),dir=path.dirname(target);if(!/[?*\[]/.test(dir)){const pattern=new RegExp('^'+base.replace(/[.+^${}()|[\]\\]/g,'\\$&').replace(/\*/g,'.*').replace(/\?/g,'.')+'$');try{for(const name of await fs.promises.readdir(dir))if(pattern.test(name))await read(path.join(dir,name));}catch{}}}}
   }
  }
 }
 await read(path.join(os.homedir(),'.ssh/config')); return [...found].sort();
}
async function config(host) {
 if (!/^[\w.:-]+$/.test(host) || host.startsWith('-')) throw Error('Invalid SSH host name');
 const {stdout} = await exec('/usr/bin/ssh',['-G','--',host],{maxBuffer:1024*1024});
 const fields={}; for (const l of stdout.split('\n')) {const i=l.indexOf(' ');if(i>0){const k=l.slice(0,i),v=l.slice(i+1); (fields[k] ||= []).push(v);}}

 return {host:fields.hostname?.[0]||host, port:Number(fields.port?.[0]||22), username:fields.user?.[0]||os.userInfo().username, identities:fields.identityfile||[], jump:fields.proxyjump?.[0]||'none', proxy:fields.proxycommand?.[0], fdpass:fields.proxyusefdpass?.[0],
  agent:fields.identityagent?.[0], identitiesOnly:fields.identitiesonly?.[0]==='yes', hostKeyAlias:fields.hostkeyalias?.[0]};
}
async function connection(host, trail=[], override={}, needSftp=true) {
 const cacheKey=`${override.username||''}@${host}:${override.port||''}:${needSftp}`;
 if (suspended) throw Error('SSH is disconnected. Choose Reconnect to resume.');
 if (trail.includes(cacheKey)) throw Error('ProxyJump cycle detected');
 if(clients.has(cacheKey)) return clients.get(cacheKey);
 setStatus('$(sync~spin) SSH: Connecting', `Connecting to ${host}`);
 const promise=(async()=>{
  const cfg={...await config(host),...override}, pins=context.globalState.get('sshworkflows.hostkeys',{}), id=`${cfg.hostKeyAlias || cfg.host}:${cfg.port}`;
  let sock, jump;
  if(cfg.jump && cfg.jump!=='none') {
   const hops=cfg.jump.split(',');const currentHop=hops.pop();
   const m=currentHop.match(/^(?:([^@]+)@)?([^:]+)(?::(\d+))?$/);
   if(!m) throw Error('Invalid ProxyJump setting.');
   const jumpOverride={};if(m[1])jumpOverride.username=m[1];if(m[3])jumpOverride.port=Number(m[3]);if(hops.length)jumpOverride.jump=hops.join(',');
   jump=await connection(m[2],[...trail,cacheKey],jumpOverride,false);
   sock=await new Promise((resolve,reject)=>jump.client.forwardOut('127.0.0.1',0,cfg.host,cfg.port,(e,s)=>e?reject(e):resolve(s)));
  }
  let proxy;
  if(!sock && cfg.proxy && cfg.proxy !== 'none'){
   if(cfg.fdpass === 'yes')throw Error('ProxyUseFdpass is unsupported for file browsing.');
   const tokens={h:cfg.host,n:host,p:String(cfg.port),r:cfg.username,'%':'%'};
   const command=cfg.proxy.replace(/%([%a-zA-Z])/g,(_,token)=>{
    if(!Object.hasOwn(tokens,token)) throw Error(`ProxyCommand token %${token} is unsupported.`);
    const value=tokens[token];
    if(token!=='%' && !/^[a-zA-Z0-9_.:@-]+$/.test(value))throw Error('Unsafe ProxyCommand token value.');
    return value;
   });
   proxy=spawn(os.userInfo().shell||'/bin/sh',['-c',command],{stdio:['pipe','pipe','ignore']});
   sock=Duplex.from({readable:proxy.stdout,writable:proxy.stdin});
   proxy.on('error',error=>sock.destroy(error));
  }
  const agent=cfg.agent==='none'?undefined:!cfg.agent||cfg.agent==='SSH_AUTH_SOCK'?process.env.SSH_AUTH_SOCK:expand(cfg.agent);
  const keys=[]; for(const file of cfg.identities){try{keys.push(await fs.promises.readFile(expand(file)));}catch{}}
  const client=new Client(); let errorMessage; let passwordAttempts=0, keyboardTried=false, noneTried=false, agentTried=false, keyIndex=0;
  const ready=new Promise((resolve,reject)=>{
   client.on('ready',resolve).on('error',e=>reject(Error(errorMessage||e.message)));
   client.connect({host:cfg.host,port:cfg.port,sock,username:cfg.username,readyTimeout:Math.max(10,setting('connectTimeout',120,host))*1000,
    hostVerifier:(key,done)=>{const fingerprint='SHA256:'+crypto.createHash('sha256').update(key).digest('base64').replace(/=+$/,'');
     if(pins[id]) {if(pins[id]!==fingerprint)errorMessage=`Host key changed for ${id}. Connection refused. Expected ${pins[id]}, received ${fingerprint}.`;return done(pins[id]===fingerprint);}
     vscode.window.showWarningMessage(`Verify SSH host key for ${id}: ${fingerprint}`,{modal:true},'Trust this key').then(async choice=>{if(choice!=='Trust this key'){errorMessage='Host key was not trusted.';return done(false);}pins[id]=fingerprint;await context.globalState.update('sshworkflows.hostkeys',pins);done(true);},()=>done(false));},
    authHandler:(methods,partial,done)=>{(async()=>{
      if(!noneTried){noneTried=true;return {type:'none',username:cfg.username};}
      if(methods?.includes('publickey')){
       if(!agentTried && !cfg.identitiesOnly && agent){agentTried=true;return {type:'agent',username:cfg.username,agent};}
       while(keyIndex<keys.length){const key=keys[keyIndex++];let parsed=require('ssh2').utils.parseKey(key);let passphrase;if(parsed instanceof Error&&/encrypted|passphrase/i.test(parsed.message)){passphrase=await vscode.window.showInputBox({prompt:`SSH key passphrase for ${host}`,password:true,ignoreFocusOut:true});if(passphrase===undefined)continue;parsed=require('ssh2').utils.parseKey(key,passphrase);}if(!(parsed instanceof Error)) return {type:'publickey',username:cfg.username,key,passphrase};}
      }
      if(methods?.includes('password') && passwordAttempts++<2){const password=await vscode.window.showInputBox({prompt:`SSH password for ${cfg.username}@${host}`,password:true,ignoreFocusOut:true});if(password!==undefined)return {type:'password',username:cfg.username,password};}
      if(methods?.includes('keyboard-interactive')&&!keyboardTried){keyboardTried=true;return {type:'keyboard-interactive',username:cfg.username,prompt:async(name,instructions,lang,prompts,finish)=>{const answers=[];for(const p of prompts){const value=await vscode.window.showInputBox({prompt:`${host}: ${p.prompt}`,password:!p.echo,ignoreFocusOut:true});if(value===undefined)return finish([]);answers.push(value);}finish(answers);}};}
      return false;
     })().then(done,()=>done(false));}
   });
  });
  try{await ready;const sftp=needSftp?await new Promise((resolve,reject)=>client.sftp((e,s)=>e?reject(e):resolve(s))):undefined;client.on('close',()=>{proxy?.kill();if(clients.get(cacheKey)===promise)clients.delete(cacheKey);setStatus('$(debug-disconnect) SSH: Disconnected',`${host}: connection closed`);});setStatus(`$(${setting('readOnly',false,host)?'lock':'remote'}) SSH: ${host}`,`Connected to ${host}${setting('readOnly',false,host)?' (read only)':''}`);return {client,sftp};}
  catch(e){proxy?.kill();client.destroy();throw e;}
 })();clients.set(cacheKey,promise);try{return await promise;}catch(e){if(clients.get(cacheKey)===promise)clients.delete(cacheKey);setStatus('$(error) SSH: Error',e.message);throw e;}
}
const call=(obj,method,...args)=>new Promise((res,rej)=>obj[method](...args,(err,result)=>err?rej(err):res(result)));
const filetype = a => a.isDirectory()?vscode.FileType.Directory:a.isSymbolicLink()?vscode.FileType.SymbolicLink:vscode.FileType.File;
const stat = a=>({type:filetype(a),ctime:(a.mtime||0)*1000,mtime:(a.mtime||0)*1000,size:a.size||0});
const provider={
 onDidChangeFile: changes.event,
 watch(u){
  const k=keyOf(u);let entry=watchEntries.get(k);
  if(!entry){entry={refs:0,last:undefined,busy:false};watchEntries.set(k,entry);
   entry.timer=setInterval(async()=>{if(entry.busy||suspended)return;const pending=clients.get(`@${u.authority}::true`);if(!pending)return;entry.busy=true;try{const {sftp}=await pending;const a=await call(sftp,'stat',u.path);let fingerprint=`${a.mtime}:${a.size}:${a.mode}`;if(a.isDirectory()){const list=await call(sftp,'readdir',u.path);fingerprint=list.map(x=>`${x.filename}:${x.attrs.mtime}:${x.attrs.size}:${x.attrs.mode}`).sort().join('|');}if(entry.last!==undefined&&entry.last!==fingerprint)changes.fire([{type:vscode.FileChangeType.Changed,uri:u}]);entry.last=fingerprint;}catch{}finally{entry.busy=false;}},Math.max(5,setting('pollSeconds',15))*1000);}
  entry.refs++;return new vscode.Disposable(()=>{if(--entry.refs===0){clearInterval(entry.timer);watchEntries.delete(k);}});
 },
 async stat(u){try{const {sftp}=await connection(u.authority);return stat(await call(sftp,'stat',u.path));}catch(e){if(e.code===2)throw vscode.FileSystemError.FileNotFound(u);if(e.code===3)throw vscode.FileSystemError.NoPermissions(u);throw vscode.FileSystemError.Unavailable(e.message);}},
 async readDirectory(u){const {sftp}=await connection(u.authority);return (await call(sftp,'readdir',u.path)).filter(x=>x.filename!=='.'&&x.filename!=='..').map(x=>[x.filename,filetype(x.attrs)]);},
 async readFile(u){const {sftp}=await connection(u.authority);const content=await remoteBytes(sftp,u.path);if(!snapshots.has(keyOf(u)))snapshots.set(keyOf(u),hashOf(content));return content;},
 async writeFile(u, data, opts) {
  assertWritable(u);
  if (data.length > 16 * 1024 * 1024) throw Error('File exceeds the 16 MiB editor limit.');
  const key = keyOf(u);
  if(activeSaves.has(key)) throw Error('A save is already running for this file.');
  activeSaves.add(key);
  try {
   const { client, sftp } = await connection(u.authority);
   const abort = new AbortController();
   const close = () => abort.abort(Error('Connection lost during save. Reconnect to check the file and retry. Your edit is still open.'));
   client.once('close', close);
   const onDrop = new Promise((_, reject) => abort.signal.addEventListener('abort', () => reject(abort.signal.reason), {once:true}));
   const save = async () => {
   const abandoned = unfinishedUploads.get(key);
   if(abandoned){
    try{await call(sftp,'unlink',abandoned);unfinishedUploads.delete(key);}
    catch(error){if(error.code===2)unfinishedUploads.delete(key);}
   }
   let old;
   try { old = await call(sftp, 'lstat', u.path); } catch (e) { if(e.code !== 2) throw e; }
   if(old?.isSymbolicLink()) throw Error('Saving through symbolic links is unsupported. Open the target file instead.');
   if(old && !old.isFile()) throw Error('Only regular files can be saved.');
   if(old && !opts.overwrite) throw vscode.FileSystemError.FileExists(u);
   if(!old && !opts.create) throw vscode.FileSystemError.FileNotFound(u);
   const known = snapshots.get(key);
   const desired = hashOf(data);
   const actual = old ? await remoteHash(sftp, u.path) : undefined;
   if(interruptedSaves.get(key) === actual && actual !== undefined) {
    snapshots.set(key, actual);
    interruptedSaves.delete(key);
    if(actual === desired) return;
   }
   if((snapshots.get(key) || known) && snapshots.get(key) !== actual) {
    offerConflictActions(u);
    throw Error('Remote file changed since it was opened. Your edit remains in the editor.');
   }
   const temp = path.posix.join(path.posix.dirname(u.path), `.ssh-workflows-${crypto.randomBytes(12).toString('hex')}.tmp`);
   let created = false;
   try {
    unfinishedUploads.set(key,temp);
    const stream = sftp.createWriteStream(temp,{flags:'wx',mode:0o600});
    stream.once('open', () => { created = true; });
    await pipeline(require('stream').Readable.from([data]), stream, {signal:abort.signal});
    abort.signal.throwIfAborted();
    if(old && setting('backupBeforeSave',false,u.authority)) {
     const backup = `${u.path}.ssh-workflows-backup-${crypto.randomBytes(8).toString('hex')}`;
     await pipeline(sftp.createReadStream(u.path), sftp.createWriteStream(backup,{flags:'wx',mode:0o600}));
    }
    abort.signal.throwIfAborted();
    interruptedSaves.set(key,desired);
    await commitSave(client, [u.path,temp,actual ?? '-',desired]);
    created = false;
    unfinishedUploads.delete(key);
    interruptedSaves.delete(key);
    snapshots.set(key,desired);
    changes.fire?.([{type:old?vscode.FileChangeType?.Changed:vscode.FileChangeType?.Created,uri:u}]);
   } finally {
    if(created && !abort.signal.aborted) try { await call(sftp,'unlink',temp);unfinishedUploads.delete(key); } catch {}
   }
   };
   try { await Promise.race([save(),onDrop]); }
   finally { client.removeListener('close',close); }
  } finally {
   activeSaves.delete(key);
  }
 },
 async createDirectory(u){assertWritable(u);const {sftp}=await connection(u.authority);await call(sftp,'mkdir',u.path);},
 async delete(u,opts){assertWritable(u);const {sftp}=await connection(u.authority);const a=await call(sftp,'lstat',u.path);if(a.isDirectory()){if(opts.recursive){for(const [name] of await this.readDirectory(u))await this.delete(u.with({path:path.posix.join(u.path,name)}),opts);}await call(sftp,'rmdir',u.path);}else await call(sftp,'unlink',u.path);},
 async rename(a,b,opts){assertWritable(a);if(a.authority!==b.authority)throw Error('Cross-host rename unsupported');const {sftp}=await connection(a.authority);if(!opts.overwrite){try{await call(sftp,'stat',b.path);throw vscode.FileSystemError.FileExists(b);}catch(e){if(e.code!==2)throw e;}}await call(sftp,'rename',a.path,b.path);}
};
async function selectHost(){const list=await hosts();const pick=await vscode.window.showQuickPick([...list,{label:'$(add) Enter SSH host…',value:'manual'}],{placeHolder:'Choose an SSH host from ~/.ssh/config'});if(!pick)return;return typeof pick==='string'?pick:await vscode.window.showInputBox({prompt:'SSH host or SSH config alias',validateInput:v=>/^[\w.:-]+$/.test(v)&&!v.startsWith('-')?null:'Enter a valid host or alias'});}
async function chooseFolder(host,start){
 const {sftp}=await connection(host);let current=start || await call(sftp,'realpath','.');const history=[];
 while(true){const entries=(await call(sftp,'readdir',current)).filter(e=>e.attrs.isDirectory()&&!['.','..'].includes(e.filename)&&(setting('showHidden',false,host)||!e.filename.startsWith('.'))).sort((a,b)=>a.filename.localeCompare(b.filename));
  const items=[{label:'$(check) Open this folder',description:current,action:'open'},{label:'$(arrow-up) Parent folder',action:'up'},...(history.length?[{label:'$(arrow-left) Back',action:'back'}]:[]),{label:'$(edit) Enter path…',action:'path'},...entries.map(e=>({label:`$(folder) ${e.filename}`,name:e.filename,action:'dir'}))];
  const pick=await vscode.window.showQuickPick(items,{placeHolder:`Remote folder: ${current}`,matchOnDescription:true});if(!pick)return;
  if(pick.action==='open')return current;
  if(pick.action==='back'){current=history.pop();continue;}
  let next;
  if(pick.action==='up')next=path.posix.dirname(current);
  if(pick.action==='dir')next=path.posix.join(current,pick.name);
  if(pick.action==='path')next=await vscode.window.showInputBox({prompt:'Absolute remote folder path',value:current,validateInput:v=>v.startsWith('/')&&!v.includes('\0')?null:'Enter an absolute path'});
  if(next && next!==current){
   try{const attrs=await call(sftp,'stat',next);if(!attrs.isDirectory())throw Error('Not a directory.');await call(sftp,'readdir',next);history.push(current);current=next;}
   catch(error){await vscode.window.showErrorMessage(`Cannot open ${next}: ${error.message}`);}
  }
 }
}
async function openRemote(host,dir){await connection(host);const uri=vscode.Uri.from({scheme:'ssh-workflows',authority:host,path:dir});const entry=await provider.stat(uri);if(entry.type!==vscode.FileType.Directory)throw Error('Remote path is not a directory');const prev=context.globalState.get('sshworkflows.paths',{});prev[host]=dir;await context.globalState.update('sshworkflows.paths',prev);await saveProject(host,dir);await context.globalState.update('sshworkflows.last',{host,dir});await vscode.commands.executeCommand('vscode.openFolder',uri,{forceNewWindow:true});}
async function savedProjects(){const saved=context.globalState.get('sshworkflows.projects',[]);if(!saved.length)return vscode.window.showInformationMessage('No saved projects. Open a remote folder first.');const picked=await vscode.window.showQuickPick(saved.slice().sort((a,b)=>Number(!!b.favorite)-Number(!!a.favorite)).map(x=>({label:`$(${x.favorite?'star-full':'remote'}) ${x.label||x.host}`,description:x.dir,detail:x.host,project:x})),{placeHolder:'Saved SSH projects',matchOnDescription:true,matchOnDetail:true});if(picked){suspended=false;await openRemote(picked.project.host,picked.project.dir);}}
async function saveProject(host,dir){const list=context.globalState.get('sshworkflows.projects',[]);const index=list.findIndex(x=>x.host===host&&x.dir===dir);if(index<0){list.unshift({host,dir,label:host});await context.globalState.update('sshworkflows.projects',list.slice(0,30));}}
async function manageProjects(){const saved=context.globalState.get('sshworkflows.projects',[]);if(!saved.length)return vscode.window.showInformationMessage('No saved projects.');const item=await vscode.window.showQuickPick(saved.map(x=>({label:x.label||x.host,description:x.dir,detail:x.host,project:x})),{placeHolder:'Choose a saved project to rename or remove'});if(!item)return;const action=await vscode.window.showQuickPick([item.project.favorite?'Remove from favorites':'Add to favorites','Rename','Remove']);if(action==='Rename'){const name=await vscode.window.showInputBox({prompt:'Project name',value:item.project.label||item.project.host});if(!name)return;item.project.label=name;}else if(action==='Add to favorites'||action==='Remove from favorites'){item.project.favorite=action==='Add to favorites';}else if(action==='Remove'){const i=saved.indexOf(item.project);if(i>=0)saved.splice(i,1);}else return;await context.globalState.update('sshworkflows.projects',saved);}
function offerConflictActions(uri) {
 if(!vscode.window.showWarningMessage || !vscode.workspace.textDocuments) return;
 void vscode.window.showWarningMessage('The server file changed. Your edit is still open.','Compare with server','Save edit as a copy').then(async choice => {
  const document = vscode.workspace.textDocuments.find(doc => keyOf(doc.uri) === keyOf(uri));
  if(!document) return;
  if(choice === 'Compare with server') return compareRemote(document);
  if(choice === 'Save edit as a copy'){
   const destination = await vscode.window.showSaveDialog({defaultUri:vscode.Uri.file(path.join(os.homedir(),path.posix.basename(uri.path)+'.local-copy'))});
   if(destination?.scheme === 'file')await vscode.workspace.fs.writeFile(destination,Buffer.from(document.getText(),'utf8'));
  }
 }).catch(error=>vscode.window.showErrorMessage(error.message));
}
async function compareRemote(document){const editor=document?{document}:vscode.window.activeTextEditor;if(!editor||editor.document.uri.scheme!=='ssh-workflows')return vscode.window.showInformationMessage('Open a remote file first.');const u=editor.document.uri;const {sftp}=await connection(u.authority);const bytes=await remoteBytes(sftp,u.path);const remote=await vscode.workspace.openTextDocument({content:bytes.toString('utf8'),language:editor.document.languageId});await vscode.commands.executeCommand('vscode.diff',remote.uri,u,`Server ↔ Editor: ${path.posix.basename(u.path)}`);}
async function copyRemotePath(selected){const u=selected?.scheme==='ssh-workflows'?selected:vscode.window.activeTextEditor?.document.uri;if(!u||u.scheme!=='ssh-workflows')return vscode.window.showInformationMessage('Open a remote file first.');await vscode.env.clipboard.writeText(u.path);vscode.window.showInformationMessage('Remote path copied.');}
async function manageKeys(){const pins=context.globalState.get('sshworkflows.hostkeys',{});const names=Object.keys(pins).sort();if(!names.length)return vscode.window.showInformationMessage('No trusted SSH host keys.');const selected=await vscode.window.showQuickPick(names.map(id=>({label:id,description:pins[id],id})),{placeHolder:'Select a trusted server fingerprint'});if(!selected)return;const answer=await vscode.window.showWarningMessage(`Forget the saved fingerprint for ${selected.id}? Verify the new fingerprint independently on the next connection.`,{modal:true},'Forget');if(answer==='Forget'){delete pins[selected.id];await context.globalState.update('sshworkflows.hostkeys',pins);}}
async function connect(){const host=await selectHost();if(!host)return;suspended=false;const prev=context.globalState.get('sshworkflows.paths',{});const dir=await chooseFolder(host,prev[host]);if(dir)await openRemote(host,dir);}
async function browseCurrent(){const folder=vscode.workspace.workspaceFolders?.find(x=>x.uri.scheme==='ssh-workflows');const last=folder?{host:folder.uri.authority,dir:folder.uri.path}:context.globalState.get('sshworkflows.last');if(!last)return connect();suspended=false;const dir=await chooseFolder(last.host,last.dir);if(dir)await openRemote(last.host,dir);}
async function reconnect(){
 suspended=false;
 const folder=remoteFolder();
 if(folder){
  await provider.stat(folder.uri);
  await vscode.commands.executeCommand('workbench.files.action.refreshFilesExplorer');
  return;
 }
 const last=context.globalState.get('sshworkflows.last');if(!last)return vscode.window.showInformationMessage('No previous SSH project.');await openRemote(last.host,last.dir);}

async function terminal(selected){const folder=vscode.workspace.workspaceFolders?.find(x=>x.uri.scheme==='ssh-workflows');const last=folder?{host:folder.uri.authority,dir:folder.uri.path}:context.globalState.get('sshworkflows.last');if(!last){vscode.window.showInformationMessage('Connect to a host first.');return;}if(suspended)return vscode.window.showInformationMessage('Reconnect before opening a terminal.');
 if(selected?.scheme==='ssh-workflows'){
  const info=await provider.stat(selected);
  last.host=selected.authority;
  last.dir=info.type===vscode.FileType.Directory?selected.path:path.posix.dirname(selected.path);
 }
 const t=vscode.window.createTerminal({name:`SSH: ${last.host}`,shellPath:'/usr/bin/ssh',shellArgs:['-t','--',last.host,`cd -- '${last.dir.replace(/'/g, "'\\''")}' && exec \"\u0024{SHELL:-/bin/sh}\" -l`]});terminals.set(t,last.host);t.show();}
function activate(ctx){context=ctx;status=vscode.window.createStatusBarItem(vscode.StatusBarAlignment.Left,1000);const remote=vscode.workspace.workspaceFolders?.find(x=>x.uri.scheme==='ssh-workflows');status.text=remote?`$(remote) SSH: ${remote.uri.authority}`:'$(remote) SSH';status.tooltip='SSH Workflows';status.command='sshworkflows.menu';status.show();ctx.subscriptions.push(status,vscode.workspace.registerFileSystemProvider('ssh-workflows',provider,{isCaseSensitive:true}),vscode.commands.registerCommand('sshworkflows.menu',async()=>{const choice=await vscode.window.showQuickPick(['Connect to host','Saved projects','Manage saved projects','Open remote folder…','Reconnect last project','Open remote terminal','Compare with server','Copy remote path','Refresh Explorer','Trusted fingerprints','SSH settings','Disconnect'],{placeHolder:'SSH Workflows'});if(choice==='Connect to host')return connect().catch(e=>vscode.window.showErrorMessage(e.message));if(choice==='Saved projects')return savedProjects().catch(e=>vscode.window.showErrorMessage(e.message));if(choice==='Manage saved projects')return manageProjects();if(choice==='Compare with server')return compareRemote().catch(e=>vscode.window.showErrorMessage(e.message));if(choice==='Copy remote path')return copyRemotePath();if(choice==='Refresh Explorer')return vscode.commands.executeCommand('workbench.files.action.refreshFilesExplorer');if(choice==='Trusted fingerprints')return manageKeys();if(choice==='SSH settings')return vscode.commands.executeCommand('workbench.action.openSettings','sshWorkflows');if(choice==='Open remote folder…')return browseCurrent().catch(e=>vscode.window.showErrorMessage(e.message));if(choice==='Reconnect last project')return reconnect().catch(e=>vscode.window.showErrorMessage(e.message));if(choice==='Open remote terminal')return terminal();if(choice==='Disconnect')return vscode.commands.executeCommand('sshworkflows.disconnect');}),vscode.commands.registerCommand('sshworkflows.connect',()=>connect().catch(e=>vscode.window.showErrorMessage(e.message))),vscode.commands.registerCommand('sshworkflows.projects',()=>savedProjects().catch(e=>vscode.window.showErrorMessage(e.message))),vscode.commands.registerCommand('sshworkflows.compare',()=>compareRemote().catch(e=>vscode.window.showErrorMessage(e.message))),vscode.commands.registerCommand('sshworkflows.copyPath',copyRemotePath),vscode.commands.registerCommand('sshworkflows.keys',manageKeys),vscode.commands.registerCommand('sshworkflows.browse',()=>browseCurrent().catch(e=>vscode.window.showErrorMessage(e.message))),vscode.commands.registerCommand('sshworkflows.reconnect',()=>reconnect().catch(e=>vscode.window.showErrorMessage(e.message))),vscode.commands.registerCommand('sshworkflows.terminal',selected=>terminal(selected).catch(error=>vscode.window.showErrorMessage(error.message))),vscode.commands.registerCommand('sshworkflows.disconnect',async()=>{suspended=true;for(const t of terminals.keys())t.dispose();terminals.clear();const pending=[...clients.values()];clients.clear();for(const p of pending)p.then(({client})=>client.destroy()).catch(()=>{});setStatus('$(debug-disconnect) SSH: Disconnected');vscode.window.showInformationMessage('SSH connections and terminals closed.');}));if(vscode.workspace.onDidCloseTextDocument)ctx.subscriptions.push(vscode.workspace.onDidCloseTextDocument(doc=>{if(doc.uri.scheme==='ssh-workflows')snapshots.delete(keyOf(doc.uri));}));if(vscode.window.onDidCloseTerminal)ctx.subscriptions.push(vscode.window.onDidCloseTerminal(t=>terminals.delete(t)));if(remote && setting('autoTerminal',true,remote?.uri.authority)) connection(remote.uri.authority).then(()=>terminal()).catch(e=>vscode.window.showErrorMessage(`SSH: ${e.message}`));}
function deactivate(){for(const e of watchEntries.values())clearInterval(e.timer);watchEntries.clear();for(const p of clients.values())p.then(x=>x.client.end()).catch(()=>{});}
module.exports={activate,deactivate,provider,hosts,config,connection,chooseFolder,reconnect};
