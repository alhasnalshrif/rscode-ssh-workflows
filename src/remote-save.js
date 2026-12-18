const fs = require('fs');
const path = require('path');
const crypto = require('crypto');
const commitScript = fs.readFileSync(path.join(__dirname, '..', 'commit-save.py'));
const shellQuote = value => "'" + value.replaceAll("'", "'\\''") + "'";
const call = (obj, method, ...args) => new Promise((resolve, reject) => obj[method](...args, (error, result) => error ? reject(error) : resolve(result)));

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
module.exports = { remoteBytes, remoteHash, commitSave };
