const fixture = process.env.SSH_WORKFLOWS_TEST_DIR;
const fixturePort = Number(process.env.SSH_WORKFLOWS_TEST_PORT);
if (!fixture || !fixturePort) throw Error('Run npm test to start the isolated SSH fixture');
const Module=require('module'), child=require('child_process'), util=require('util'), fs=require('fs'), net=require('net'), {Server}=require('ssh2');
const hostkey=fs.readFileSync(`${fixture}/host`);const clientKey=`${fixture}/client`;let jumps=0, asks=0, rejectPins=false, permittedPorts=new Set([fixturePort]);
const servers=[];const mkserver=()=>new Promise(resolve=>{const s=new Server({hostKeys:[hostkey]},c=>{
 c.on('error',()=>{}); c.on('authentication',ctx=>{if(ctx.method==='password'&&ctx.password==='local-test-password')ctx.accept();else ctx.reject(['password']);});
 c.on('ready',()=>{c.on('session',accept=>{accept().on('sftp',accept=>{let sftp=accept();sftp.on('REALPATH',(id,p)=>sftp.name(id,[{filename:'/',longname:'/',attrs:{}}]));});});
 c.on('tcpip',(accept,reject,info)=>{jumps++;if(info.destIP!=='127.0.0.1'||!permittedPorts.has(info.destPort))return reject();const upstream=net.connect(info.destPort,info.destIP,()=>{const stream=accept();stream.pipe(upstream).pipe(stream)});upstream.on('error',reject);});});});
 s.listen(0,'127.0.0.1',()=>{servers.push(s);resolve(s.address().port)});});
let cfgs={};child.execFile=function(){};child.execFile[util.promisify.custom]=async(cmd,args)=>({stdout:cfgs[args[2]],stderr:''});
let state={};const commands={};const mock={EventEmitter:class{constructor(){this.event=()=>{}}},Disposable:class{},FileType:{File:1,Directory:2,SymbolicLink:64},FileSystemError:{Unavailable:e=>Error(e),FileExists:()=>Error('exists'),FileNotFound:()=>Error('not found'),NoPermissions:()=>Error('permission')},StatusBarAlignment:{Left:1},window:{showInformationMessage:async()=>{},createStatusBarItem:()=>({show(){}}),showWarningMessage:async()=>rejectPins?'Cancel':'Trust this key',showInputBox:async o=>{if(!o.password)throw Error('unexpected input');asks++;return 'local-test-password';},showQuickPick:async()=>({action:'open'})},workspace:{registerFileSystemProvider:()=>({})},commands:{registerCommand:(n,f)=>{commands[n]=f;return {}},executeCommand:async(n,...args)=>{state.executed={n,args}}},Uri:{from:o=>o}};
const original=Module._load;Module._load=function(n,...a){return n==='vscode'?mock:original.call(this,n,...a)};const ext=require('../extension');ext.activate({globalState:{get:(k,d)=>state[k]||d,update:async(k,v)=>state[k]=v},subscriptions:[]});
const config=(port,identity,jump='none')=>`hostname 127.0.0.1\nport ${port}\nuser ${require('os').userInfo().username}\nidentityfile ${identity}\nproxyjump ${jump}\nproxycommand none\n`;
(async()=>{const passwordPort=await mkserver(),jumpPort=await mkserver(),jump2Port=await mkserver();permittedPorts.add(jump2Port);cfgs.password=config(passwordPort,'/nonexistent');cfgs.jump=config(jumpPort,'/nonexistent');cfgs.jump2=config(jump2Port,'/nonexistent');cfgs.target=config(fixturePort,clientKey,'jump,jump2');
 const p=await ext.connection('password');if(!p.sftp||asks!==1)throw Error('password authentication failed');
 cfgs.proxy=config(fixturePort,clientKey).replace('proxycommand none','proxycommand nc %h %p');
 const proxied=await ext.connection('proxy');if(!proxied.sftp)throw Error('ProxyCommand failed');
 const via=await ext.connection('target');if(!via.sftp||jumps!==2)throw Error('ProxyJump failed');
 const home=await ext.chooseFolder('target',`${fixture}/project`);if(home!==`${fixture}/project`)throw Error('folder picker failed');
 const file={authority:'target',path:`${fixture}/project/atomic-test.txt`,with(x){return {...this,...x}}};fs.writeFileSync(file.path,'original');
 if(process.platform==='darwin'){child.spawnSync('/usr/bin/xattr',['-w','com.example.ssh-workflows','retain',file.path]);child.spawnSync('/bin/chmod',['+a','everyone deny execute',file.path]);}
 const saved=via.client.exec;via.client.exec=function(command,cb){cb(Error('simulated failure'))};let failed=false;try{await ext.provider.writeFile(file,Buffer.from('new'),{create:true,overwrite:true})}catch{failed=true}via.client.exec=saved;if(!failed||fs.readFileSync(file.path,'utf8')!=='original')throw Error('failed save corrupted file');if(fs.readdirSync(`${fixture}/project`).some(x=>x.includes('.ssh-workflows-')))throw Error('temp file left behind');
 await ext.provider.writeFile(file,Buffer.from('safe'),{create:true,overwrite:true});if(fs.readFileSync(file.path,'utf8')!=='safe')throw Error('atomic save failed');
 if(process.platform==='darwin'){
 const attr=child.spawnSync('/usr/bin/xattr',['-p','com.example.ssh-workflows',file.path],{encoding:'utf8'});
 const acl=child.spawnSync('/bin/ls',['-le',file.path],{encoding:'utf8'});
 if(attr.stdout.trim()!=='retain'||!acl.stdout.includes('everyone deny execute'))throw Error('ACL or extended attribute lost');
 }
 await ext.provider.readFile(file);fs.writeFileSync(file.path,'external update');let conflict=false;try{await ext.provider.writeFile(file,Buffer.from('my edit'),{create:false,overwrite:true})}catch(e){conflict=e.message.includes('changed since')}if(!conflict||fs.readFileSync(file.path,'utf8')!=='external update')throw Error('external conflict not protected');
 const symbolic={...file,path:`${fixture}/project/test-link`};try{fs.unlinkSync(symbolic.path)}catch{}fs.symlinkSync(file.path,symbolic.path);let denied=false;try{await ext.provider.writeFile(symbolic,Buffer.from('unsafe'),{create:true,overwrite:true})}catch(e){denied=e.message.includes('symbolic')}if(!denied||fs.readFileSync(file.path,'utf8')!=='external update')throw Error('symlink not protected');fs.unlinkSync(symbolic.path);
 state['sshworkflows.last']={host:'target',dir:`${fixture}/project`};await ext.reconnect();if(state.executed?.args[0].authority!=='target')throw Error('reconnect failed');
 await commands['sshworkflows.disconnect']();let stopped=false;try{await ext.connection('target')}catch(e){stopped=e.message.includes('disconnected')}if(!stopped)throw Error('Disconnect did not block new connections');await ext.reconnect();const again=await ext.connection('target');if(!again.sftp||jumps<4)throw Error('connection not re-established');
 await commands['sshworkflows.disconnect']();const id='127.0.0.1:'+passwordPort;state['sshworkflows.hostkeys'][id]='SHA256:wrong';await ext.reconnect();let refused=false;try{await ext.connection('password')}catch(e){refused=e.message.includes('Host key changed')}if(!refused)throw Error('changed host key was not rejected');console.log('PASS password, ProxyJump, ProxyCommand, folder browser, atomic save, ACL/xattr, external conflict, symlink safety, disconnect, reconnect, changed host key rejection');
 ext.deactivate();servers.forEach(s=>s.close());setTimeout(()=>process.exit(0),100);
})().catch(e=>{console.error(e);ext.deactivate();servers.forEach(s=>s.close());setTimeout(()=>process.exit(1),100)});
