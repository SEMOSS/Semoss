'use strict';

// Run from the repository root: node --test js/test/node_worker_packages.test.js
// Starts the real worker and runs agent code in it, because a package can work in plain Node
// and still fail in the worker: agent code runs in a vm context, where Object, Uint8Array and
// the other built-ins are not the ones the packages see.
const { test, before, after } = require('node:test');
const assert = require('node:assert/strict');
const fs = require('node:fs');
const net = require('node:net');
const os = require('node:os');
const path = require('node:path');
const { spawn } = require('node:child_process');
const nodeEnv = path.resolve(__dirname, '../node_env');
const workerScript = path.resolve(__dirname, '../gaas_node_worker.js');
const packages = Object.keys(JSON.parse(fs.readFileSync(path.join(nodeEnv, 'package.json'), 'utf8')).dependencies);
const folder = fs.mkdtempSync(path.join(os.tmpdir(), 'semoss-node-worker-'));
const EPOC_BYTES = 20;
const pending = new Map();
let worker;
let socket;
let calls = 0;

function freePort() {
  return new Promise((resolve, reject) => {
    const server = net.createServer();
    server.on('error', reject);
    server.listen(0, '127.0.0.1', () => {
      const { port } = server.address();
      server.close(() => resolve(port));
    });
  });
}

// The worker needs a moment before it listens, so a refused connection is tried again.
async function connect(port) {
  for (let attempt = 0; attempt < 100; attempt++) {
    assert.equal(worker.exitCode, null, 'the worker stopped before it accepted a connection');
    const connected = await new Promise(resolve => {
      const candidate = net.connect(port, '127.0.0.1');
      candidate.once('connect', () => resolve(candidate));
      candidate.once('error', () => resolve(null));
    });
    if (connected) { return connected; }
    await new Promise(resolve => setTimeout(resolve, 100));
  }
  throw new Error('the worker did not accept a connection');
}

// Worker to client: a 4 byte length, then the JSON. Printed text arrives as STDOUT messages.
function readAnswers() {
  let buffer = Buffer.alloc(0);
  socket.on('data', chunk => {
    buffer = Buffer.concat([buffer, chunk]);
    while (buffer.length >= 4 && buffer.length >= 4 + buffer.readUInt32BE(0)) {
      const end = 4 + buffer.readUInt32BE(0);
      const message = JSON.parse(buffer.subarray(4, end).toString('utf8'));
      buffer = buffer.subarray(end);
      const call = message.operation === 'NODE' ? pending.get(message.epoc) : undefined;
      if (!call) { continue; }
      pending.delete(message.epoc);
      if (message.ex) { call.reject(new Error(message.ex)); } else { call.resolve(message.payload[0].result); }
    }
  });
  socket.on('close', () => {
    for (const call of pending.values()) { call.reject(new Error('the worker closed the connection')); }
    pending.clear();
  });
}

// Runs a function's source as agent code and returns its result. Nothing from this file is in
// scope there, and every call gets its own insight, so the tests share no state.
// Client to worker: a 4 byte length, a 20 byte id, then the JSON.
function runInWorker(agentCode) {
  const id = String(++calls);
  const epoc = id.padStart(EPOC_BYTES, '0');
  const body = Buffer.from(JSON.stringify({
    epoc, operation: 'NODE', insightId: 'insight-' + id, payload: [`(${agentCode})()`]
  }));
  const header = Buffer.alloc(4 + EPOC_BYTES);
  header.writeUInt32BE(body.length, 0);
  header.write(epoc, 4, 'latin1');
  return new Promise((resolve, reject) => {
    pending.set(epoc, { resolve, reject });
    socket.write(Buffer.concat([header, body]));
  });
}

before(async () => {
  assert.ok(fs.existsSync(path.join(nodeEnv, 'node_modules')), 'run npm ci --omit=dev in js/node_env first');
  const port = await freePort();
  worker = spawn(process.execPath, [workerScript, '--port', String(port), '--insight_folder', folder,
    '--timeout', '-1', '--logger_level', 'WARNING', '--node_env', nodeEnv], { stdio: ['ignore', 'inherit', 'inherit'] });
  socket = await connect(port);
  readAnswers();
}, { timeout: 30000 });

after(async () => {
  if (socket) { socket.destroy(); }
  if (worker && worker.exitCode === null) {
    const stopped = new Promise(resolve => worker.once('exit', resolve));
    worker.kill();
    await stopped;
  }
  fs.rmSync(folder, { recursive: true, force: true });
});

// The list comes from package.json, so a package that is added there is checked as well.
for (const name of packages) {
  test(`${name} loads`, async () => {
    assert.match(await runInWorker(`() => typeof require(${JSON.stringify(name)})`), /^(object|function)$/);
  });
}

test('jszip accepts every kind of content that agent code creates', async () => {
  const result = await runInWorker(async () => {
    const JSZip = require('jszip');
    const zip = new JSZip();
    zip.file('text.txt', 'caf\u00e9');
    zip.file('folder/bytes.bin', new Uint8Array([1, 2, 255]));
    zip.file('array-buffer.bin', new Uint8Array([3, 4]).buffer);
    zip.file('buffer.bin', Buffer.from([5, 6]));
    const saved = await zip.generateAsync({ type: 'nodebuffer', compression: 'DEFLATE' });
    const read = await JSZip.loadAsync(saved);
    const bytes = async name => Array.from(await read.file(name).async('uint8array'));
    return {
      text: await read.file('text.txt').async('string'),
      bytes: await bytes('folder/bytes.bin'),
      arrayBuffer: await bytes('array-buffer.bin'),
      buffer: await bytes('buffer.bin')
    };
  });
  assert.deepEqual(result, { text: 'caf\u00e9', bytes: [1, 2, 255], arrayBuffer: [3, 4], buffer: [5, 6] });
});

test('papaparse reads and writes CSV', async () => {
  const result = await runInWorker(() => {
    const Papa = require('papaparse');
    return {
      rows: Papa.parse('id,note\n1,"x, ""y"""\n2,z', { header: true, dynamicTyping: true }).data,
      delimiter: Papa.parse('a;b\n1;2').meta.delimiter,
      csv: Papa.unparse([{ id: 1, note: 'q"r' }, { id: 2, note: null }]),
      escaped: Papa.unparse([['=SUM(A1)', 'plain']], { escapeFormulae: true })
    };
  });
  assert.deepEqual(result.rows, [{ id: 1, note: 'x, "y"' }, { id: 2, note: 'z' }]);
  assert.equal(result.delimiter, ';');
  assert.equal(result.csv, 'id,note\r\n1,"q""r"\r\n2,');
  assert.equal(result.escaped, '"\'=SUM(A1)",plain');
});

test('mathjs evaluates expressions', async () => {
  const expected = {
    '1/3 + 1/7': '0.47619047619',
    'sqrt(-4)': '2i',
    '(2 + 3i) * (1 - i)': '5 + i',
    'det([1, 2; 3, 4])': '-2',
    'inv([2, 0; 0, 4])': '[[0.5, 0], [0, 0.25]]',
    '[1, 2; 3, 4] * [5, 6; 7, 8]': '[[19, 22], [43, 50]]',
    '[1, 2, 3] .* [4, 5, 6]': '[4, 10, 18]',
    'variance([1, 2; 3, 4], 1)': '[2, 2]',
    'variance([1, 2; 3, 4], 2)': '[0.5, 0.5]',
    'std([2, 4, 6])': '2',
    'median(1, 2, 3, 4)': '2.5',
    'fraction(1, 3) + fraction(1, 6)': '1/2',
    'mod(-7, 3)': '2',
    'combinations(10, 3)': '120',
    '90 km/h to m/s': '25 m / s',
    'derivative("x^2 + 3x", "x")': '2 * x + 3',
    'simplify("2x + 3x")': '5 * x'
  };
  const actual = await runInWorker(`() => {
    const { evaluate, format } = require('mathjs');
    return Object.fromEntries(${JSON.stringify(Object.keys(expected))}.map(text => [text, format(evaluate(text), 12)]));
  }`);
  assert.deepEqual(actual, expected);
});

test('react and react-icons render to HTML', async () => {
  const result = await runInWorker(() => {
    const React = require('react');
    const { renderToStaticMarkup } = require('react-dom/server');
    const { FaBeer } = require('react-icons/fa');
    return {
      element: renderToStaticMarkup(React.createElement('div', { className: 'a', style: { marginTop: 4 }, title: '<"&' },
        ['x', 1].map((child, index) => React.createElement('b', { key: index }, child)))),
      icon: renderToStaticMarkup(React.createElement(FaBeer, { color: '#cc0000', size: '64' }))
    };
  });
  assert.equal(result.element, '<div class="a" style="margin-top:4px" title="&lt;&quot;&amp;"><b>x</b><b>1</b></div>');
  assert.match(result.icon, /^<svg [^>]*color="#cc0000"[^>]*><path d="[^"]+"><\/path><\/svg>$/);
  assert.match(result.icon, /height="64" width="64"/);
});

// The pptx skill turns icons into pictures this way.
test('sharp draws an icon and writes each image format', async () => {
  const result = await runInWorker(async () => {
    const React = require('react');
    const { renderToStaticMarkup } = require('react-dom/server');
    const { FaSquare } = require('react-icons/fa');
    const sharp = require('sharp');
    const svg = renderToStaticMarkup(React.createElement(FaSquare, { color: '#cc0000', size: '64' }));
    const { data, info } = await sharp(await sharp(Buffer.from(svg)).png().toBuffer())
      .ensureAlpha().raw().toBuffer({ resolveWithObject: true });
    const center = 4 * (info.width * Math.floor(info.height / 2) + Math.floor(info.width / 2));
    const formats = {};
    const plain = sharp({ create: { width: 60, height: 40, channels: 3, background: '#3366cc' } });
    for (const format of ['png', 'jpeg', 'webp', 'gif', 'tiff']) {
      const image = await sharp(await plain.clone().resize(30, 20)[format]().toBuffer()).metadata();
      formats[format] = [image.format, image.width, image.height];
    }
    return { size: [info.width, info.height], center: Array.from(data.subarray(center, center + 4)), formats };
  });
  assert.deepEqual(result.size, [64, 64]);
  assert.deepEqual(result.center, [204, 0, 0, 255]);
  for (const [format, image] of Object.entries(result.formats)) { assert.deepEqual(image, [format, 30, 20]); }
});

test('fast-xml-parser, zod, lodash, dayjs and uuid return the expected values', async () => {
  const result = await runInWorker(() => {
    const { XMLParser, XMLBuilder } = require('fast-xml-parser');
    const { z } = require('zod');
    const uuid = require('uuid');
    const shape = z.object({ a: z.number() });
    return {
      parsed: new XMLParser({ ignoreAttributes: false }).parse('<a b="1"><c>2</c><c>&lt;</c></a>'),
      built: new XMLBuilder({}).build({ a: { c: [1, 2] } }),
      accepted: shape.safeParse({ a: 1 }).success,
      refused: shape.safeParse({ a: 'x' }).success,
      chunks: require('lodash').chunk([1, 2, 3], 2),
      date: require('dayjs')('2026-01-31').add(1, 'month').format('YYYY-MM-DD'),
      uuid: uuid.v5('semoss', uuid.v5.URL) === uuid.v5('semoss', uuid.v5.URL) && uuid.validate(uuid.v4())
    };
  });
  assert.deepEqual(result, {
    parsed: { a: { c: [2, '<'], '@_b': '1' } },
    built: '<a><c>1</c><c>2</c></a>',
    accepted: true,
    refused: false,
    chunks: [[1, 2], [3]],
    date: '2026-02-28',
    uuid: true
  });
});
