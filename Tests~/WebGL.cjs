// Run with Node.js. Exercise the actual Unity JS bridge against a controlled browser socket.
const assert = require('node:assert/strict');
const fs = require('node:fs');
const vm = require('node:vm');
const heap = new Uint8Array(64);
const context = {
    TextEncoder, ArrayBuffer, Uint8Array, HEAPU8: heap, UTF8ToString: value => value,
    _malloc: () => 1, _free: () => {}, autoAddDeps() {}, mergeInto() {}, LibraryManager: {},
    WebSocket: class {
        readyState = 0;
        close() { this.readyState = 3; }
    },
    Module: { preRun: [] },
    getWasmTableEntry: callback => callback
};
for (const file of ['jspre', 'jslib'])
    vm.runInNewContext(fs.readFileSync(__dirname + '/../WebSocket/NativeWebSocket.' + file, 'utf8'), context);
context.Module.preRun.forEach(callback => callback());
const api = context.LibraryWebSocket;
const state = context.webSocketState = api.$webSocketState;
const messages = [];
api.WebSocketSetOnMessage((id, address, length, binary) => messages.push([id, ...heap.slice(address, address + length), binary]));
for (let i = 0; i < 100; ++i) {
    const id = api.WebSocketAllocate('ws://localhost/');
    assert.equal(api.WebSocketConnect(id), 0);
    const socket = state.instances[id].ws;
    if (i === 0) {
        socket.readyState = 1;
        socket.onmessage({data: 'A'});
        socket.onmessage({data: new Uint8Array([0, 255]).buffer});
        socket.onclose({code: 1000});
        assert.equal(api.WebSocketConnect(id), 0);
    }
    const current = state.instances[id].ws;
    api.WebSocketFree(id);
    api.WebSocketFree(id);
    assert.equal(current.readyState, 3);
    assert.equal(current.onmessage, null);
    assert.equal(Object.keys(state.instances).length, 0);
}
assert.deepEqual(messages, [[0, 65, 0], [0, 0, 255, 1]]);
console.log('OK JS bridge text/binary callbacks, reconnect, 100 handle releases');
