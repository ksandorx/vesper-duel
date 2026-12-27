var Cg=Object.create;var Ih=Object.defineProperty;var Rg=Object.getOwnPropertyDescriptor;var Pg=Object.getOwnPropertyNames;var Lg=Object.getPrototypeOf,Ig=Object.prototype.hasOwnProperty;var oe=(n,e)=>()=>(e||n((e={exports:{}}).exports,e),e.exports);var Ug=(n,e,t,i)=>{if(e&&typeof e=="object"||typeof e=="function")for(let s of Pg(e))!Ig.call(n,s)&&s!==t&&Ih(n,s,{get:()=>e[s],enumerable:!(i=Rg(e,s))||i.enumerable});return n};var vn=(n,e,t)=>(t=n!=null?Cg(Lg(n)):{},Ug(e||!n||!n.__esModule?Ih(t,"default",{value:n,enumerable:!0}):t,n));var Mn=oe((hb,Dh)=>{"use strict";var Uh=["nodebuffer","arraybuffer","fragments"],Nh=typeof Blob<"u";Nh&&Uh.push("blob");Dh.exports={BINARY_TYPES:Uh,CLOSE_TIMEOUT:3e4,EMPTY_BUFFER:Buffer.alloc(0),GUID:"258EAFA5-E914-47DA-95CA-C5AB0DC85B11",hasBlob:Nh,kForOnEventAttribute:Symbol("kIsForOnEventAttribute"),kListener:Symbol("kListener"),kStatusCode:Symbol("status-code"),kWebSocket:Symbol("websocket"),NOOP:()=>{}}});var Gs=oe((ub,Gi)=>{"use strict";var{websocketMask:Oh,websocketUnmask:Ng}=require("http"),{types:{isAnyArrayBuffer:Dg}}=require("util"),{EMPTY_BUFFER:Bh}=Mn(),Hr=Buffer[Symbol.species];function Og(n,e){if(n.length===0)return Bh;if(n.length===1)return n[0];let t=Buffer.allocUnsafe(e),i=0;for(let s=0;s<n.length;s++){let r=n[s];t.set(r,i),i+=r.length}return i<e?new Hr(t.buffer,t.byteOffset,i):t}function Bg(n,e){if(n.length===0)return Bh;if(n.length===1){let s=n[0];if(s.length===s.buffer.byteLength)return s;let r=Buffer.allocUnsafeSlow(s.length);return r.set(s),r}let t=Buffer.allocUnsafeSlow(e),i=0;for(let s=0;s<n.length;s++){let r=n[s];t.set(r,i),i+=r.length}return i<e?new Hr(t.buffer,t.byteOffset,i):t}function Ta(n,e,t,i,s){for(let r=0;r<s;r++)t[i+r]=n[r]^e[r&3]}function Aa(n,e){for(let t=0;t<n.length;t++)n[t]^=e[t&3]}function Fg(n){return n.length===n.buffer.byteLength?n.buffer:n.buffer.slice(n.byteOffset,n.byteOffset+n.length)}function Ca(n){if(Ca.readOnly=!0,Buffer.isBuffer(n))return n;let e;return Dg(n)?e=new Hr(n):ArrayBuffer.isView(n)?e=new Hr(n.buffer,n.byteOffset,n.byteLength):(e=Buffer.from(n),Ca.readOnly=!1),e}Gi.exports={concat:Og,concatSlow:Bg,mask:Ta,toArrayBuffer:Fg,toBuffer:Ca,unmask:Aa};if(Oh)Gi.exports.mask=function(n,e,t,i,s){s<24?Ta(n,e,t,i,s):Oh(n,e,t,i,s)},Gi.exports.unmask=function(n,e){n.length<24?Aa(n,e):Ng(n,e)};else if(!process.env.WS_NO_BUFFER_UTIL)try{let n=require("bufferutil");Gi.exports.mask=function(e,t,i,s,r){r<48?Ta(e,t,i,s,r):n.mask(e,t,i,s,r)},Gi.exports.unmask=function(e,t){e.length<32?Aa(e,t):n.unmask(e,t)}}catch{}});var zh=oe((fb,kh)=>{"use strict";var Fh=Symbol("kDone"),Ra=Symbol("kRun"),Pa=class{constructor(e){this[Fh]=()=>{this.pending--,this[Ra]()},this.concurrency=e||1/0,this.jobs=[],this.pending=0}add(e){this.jobs.push(e),this[Ra]()}[Ra](){if(this.pending!==this.concurrency&&this.jobs.length){let e=this.jobs.shift();this.pending++,e(this[Fh])}}};kh.exports=Pa});var qi=oe((db,qh)=>{"use strict";var Ws=require("zlib"),La=Gs(),kg=zh(),{kStatusCode:Hh,NOOP:zg}=Mn(),Vg=Buffer[Symbol.species],Hg=Buffer.from([0,0,255,255]),qs=Symbol("permessage-deflate"),Sn=Symbol("total-length"),Wi=Symbol("callback"),Vn=Symbol("buffers"),Vh=/^(?:[89]|1[0-5])$/,Gr,Ia=class{constructor(e){if(this._options=e||{},this._threshold=this._options.threshold!==void 0?this._options.threshold:1024,this._maxPayload=this._options.maxPayload|0,this._isServer=!!this._options.isServer,this._deflate=null,this._inflate=null,this.params=null,!Gr){let t=this._options.concurrencyLimit!==void 0?this._options.concurrencyLimit:10;Gr=new kg(t)}}static get extensionName(){return"permessage-deflate"}offer(){let e={};return this._options.serverNoContextTakeover&&(e.server_no_context_takeover=!0),this._options.clientNoContextTakeover&&(e.client_no_context_takeover=!0),this._options.serverMaxWindowBits&&(e.server_max_window_bits=this._options.serverMaxWindowBits),this._options.clientMaxWindowBits?e.client_max_window_bits=this._options.clientMaxWindowBits:this._options.clientMaxWindowBits==null&&(e.client_max_window_bits=!0),e}accept(e){return e=this.normalizeParams(e),this.params=this._isServer?this.acceptAsServer(e):this.acceptAsClient(e),this.params}cleanup(){if(this._inflate&&(this._inflate.close(),this._inflate=null),this._deflate){let e=this._deflate[Wi];this._deflate.close(),this._deflate=null,e&&e(new Error("The deflate stream was closed while data was being processed"))}}acceptAsServer(e){let t=this._options,i=e.find(s=>!(t.serverNoContextTakeover===!1&&s.server_no_context_takeover||s.server_max_window_bits&&(t.serverMaxWindowBits===!1||typeof t.serverMaxWindowBits=="number"&&t.serverMaxWindowBits>s.server_max_window_bits)||typeof t.clientMaxWindowBits=="number"&&(typeof s.client_max_window_bits=="number"?t.clientMaxWindowBits>s.client_max_window_bits:!s.client_max_window_bits)));if(!i)throw new Error("None of the extension offers can be accepted");return t.serverNoContextTakeover&&(i.server_no_context_takeover=!0),t.clientNoContextTakeover&&(i.client_no_context_takeover=!0),typeof t.serverMaxWindowBits=="number"&&(i.server_max_window_bits=t.serverMaxWindowBits),typeof t.clientMaxWindowBits=="number"?i.client_max_window_bits=t.clientMaxWindowBits:(i.client_max_window_bits===!0||t.clientMaxWindowBits===!1)&&delete i.client_max_window_bits,i}acceptAsClient(e){if(e.length>1)throw new Error("Multiple extension negotiation responses");let t=e[0];if(!t.client_no_context_takeover)this._options.clientNoContextTakeover&&(t.client_no_context_takeover=!0);else if(this._options.clientNoContextTakeover===!1)throw new Error('Unexpected parameter "client_no_context_takeover"');if(this._options.serverNoContextTakeover&&!t.server_no_context_takeover)throw new Error('Missing parameter "server_no_context_takeover"');if(!t.client_max_window_bits)typeof this._options.clientMaxWindowBits=="number"&&(t.client_max_window_bits=this._options.clientMaxWindowBits);else if(this._options.clientMaxWindowBits===!1||typeof this._options.clientMaxWindowBits=="number"&&t.client_max_window_bits>this._options.clientMaxWindowBits)throw new Error('Unexpected or invalid parameter "client_max_window_bits"');if(typeof this._options.serverMaxWindowBits=="number"&&(!t.server_max_window_bits||t.server_max_window_bits>this._options.serverMaxWindowBits))throw new Error('Missing or invalid parameter "server_max_window_bits"');return t}normalizeParams(e){return e.forEach(t=>{Object.keys(t).forEach(i=>{let s=t[i];if(s.length>1)throw new Error(`Parameter "${i}" must have only a single value`);if(s=s[0],i==="client_max_window_bits"){if(s!==!0){if(!Vh.test(s))throw new TypeError(`Invalid value for parameter "${i}": ${s}`);s=+s}else if(!this._isServer)throw new TypeError(`Invalid value for parameter "${i}": ${s}`)}else if(i==="server_max_window_bits"){if(!Vh.test(s))throw new TypeError(`Invalid value for parameter "${i}": ${s}`);s=+s}else if(i==="client_no_context_takeover"||i==="server_no_context_takeover"){if(s!==!0)throw new TypeError(`Invalid value for parameter "${i}": ${s}`)}else throw new Error(`Unknown parameter "${i}"`);t[i]=s})}),e}decompress(e,t,i){Gr.add(s=>{this._decompress(e,t,(r,o)=>{s(),i(r,o)})})}compress(e,t,i){Gr.add(s=>{this._compress(e,t,(r,o)=>{s(),i(r,o)})})}_decompress(e,t,i){let s=this._isServer?"client":"server";if(!this._inflate){let r=`${s}_max_window_bits`,o=typeof this.params[r]!="number"?Ws.Z_DEFAULT_WINDOWBITS:this.params[r];this._inflate=Ws.createInflateRaw({...this._options.zlibInflateOptions,windowBits:o}),this._inflate[qs]=this,this._inflate[Sn]=0,this._inflate[Vn]=[],this._inflate.on("error",Wh),this._inflate.on("data",Gh)}this._inflate[Wi]=i,this._inflate.write(e),t&&this._inflate.write(Hg),this._inflate.flush(()=>{if(!this._inflate)return;let o=(t?La.concat:La.concatSlow)(this._inflate[Vn],this._inflate[Sn]);this._inflate._readableState.endEmitted?(this._inflate.close(),this._inflate=null):(this._inflate[Sn]=0,this._inflate[Vn]=[],t&&this.params[`${s}_no_context_takeover`]&&this._inflate.reset()),i(null,o)})}_compress(e,t,i){let s=this._isServer?"server":"client";if(!this._deflate){let r=`${s}_max_window_bits`,o=typeof this.params[r]!="number"?Ws.Z_DEFAULT_WINDOWBITS:this.params[r];this._deflate=Ws.createDeflateRaw({...this._options.zlibDeflateOptions,windowBits:o}),this._deflate[Sn]=0,this._deflate[Vn]=[],this._deflate.on("data",Gg)}this._deflate[Wi]=i,this._deflate.write(e),this._deflate.flush(Ws.Z_SYNC_FLUSH,()=>{if(!this._deflate)return;let r=La.concat(this._deflate[Vn],this._deflate[Sn]);t&&(r=new Vg(r.buffer,r.byteOffset,r.length-4)),this._deflate[Wi]=null,this._deflate[Sn]=0,this._deflate[Vn]=[],t&&this.params[`${s}_no_context_takeover`]&&this._deflate.reset(),i(null,r)})}};qh.exports=Ia;function Gg(n){this[Vn].push(n),this[Sn]+=n.length}function Gh(n){if(this[Sn]+=n.length,this[qs]._maxPayload<1||this[Sn]<=this[qs]._maxPayload){this[Vn].push(n);return}this.removeListener("data",Gh),this.removeListener("error",Wh),this.on("error",zg),this.close(),this[qs]._inflate=null;let e=new RangeError("Max payload size exceeded");e.code="WS_ERR_UNSUPPORTED_MESSAGE_LENGTH",e[Hh]=1009,this[Wi](e)}function Wh(n){this[qs]._inflate=null,n[Hh]=1007,this[Wi](n)}});var Xi=oe((pb,Wr)=>{"use strict";var{isUtf8:Xh}=require("buffer"),{hasBlob:Wg}=Mn(),qg=[0,0,0,0,0,0,0,0,0,0,0,0,0,0,0,0,0,0,0,0,0,0,0,0,0,0,0,0,0,0,0,0,0,1,0,1,1,1,1,1,0,0,1,1,0,1,1,0,1,1,1,1,1,1,1,1,1,1,0,0,0,0,0,0,0,1,1,1,1,1,1,1,1,1,1,1,1,1,1,1,1,1,1,1,1,1,1,1,1,1,1,0,0,0,1,1,1,1,1,1,1,1,1,1,1,1,1,1,1,1,1,1,1,1,1,1,1,1,1,1,1,1,1,0,1,0,1,0];function Xg(n){return n>=1e3&&n<=1014&&n!==1004&&n!==1005&&n!==1006||n>=3e3&&n<=4999}function Ua(n){let e=n.length,t=0;for(;t<e;)if((n[t]&128)===0)t++;else if((n[t]&224)===192){if(t+1===e||(n[t+1]&192)!==128||(n[t]&254)===192)return!1;t+=2}else if((n[t]&240)===224){if(t+2>=e||(n[t+1]&192)!==128||(n[t+2]&192)!==128||n[t]===224&&(n[t+1]&224)===128||n[t]===237&&(n[t+1]&224)===160)return!1;t+=3}else if((n[t]&248)===240){if(t+3>=e||(n[t+1]&192)!==128||(n[t+2]&192)!==128||(n[t+3]&192)!==128||n[t]===240&&(n[t+1]&240)===128||n[t]===244&&n[t+1]>143||n[t]>244)return!1;t+=4}else return!1;return!0}function Yg(n){return Wg&&typeof n=="object"&&typeof n.arrayBuffer=="function"&&typeof n.type=="string"&&typeof n.stream=="function"&&(n[Symbol.toStringTag]==="Blob"||n[Symbol.toStringTag]==="File")}Wr.exports={isBlob:Yg,isValidStatusCode:Xg,isValidUTF8:Ua,tokenChars:qg};if(Xh)Wr.exports.isValidUTF8=function(n){return n.length<24?Ua(n):Xh(n)};else if(!process.env.WS_NO_UTF_8_VALIDATE)try{let n=require("utf-8-validate");Wr.exports.isValidUTF8=function(e){return e.length<32?Ua(e):n(e)}}catch{}});var Ba=oe((mb,Qh)=>{"use strict";var{Writable:Zg}=require("stream"),Yh=qi(),{BINARY_TYPES:Jg,EMPTY_BUFFER:Zh,kStatusCode:$g,kWebSocket:Kg}=Mn(),{concat:Na,toArrayBuffer:jg,unmask:Qg}=Gs(),{isValidStatusCode:e0,isValidUTF8:Jh}=Xi(),Xs=Buffer[Symbol.species],qt=0,$h=1,Kh=2,jh=3,Yi=4,Da=5,qr=6,Oa=class extends Zg{constructor(e={}){super(),this._allowSynchronousEvents=e.allowSynchronousEvents!==void 0?e.allowSynchronousEvents:!0,this._binaryType=e.binaryType||Jg[0],this._extensions=e.extensions||{},this._isServer=!!e.isServer,this._maxBufferedChunks=e.maxBufferedChunks|0,this._maxFragments=e.maxFragments|0,this._maxPayload=e.maxPayload|0,this._skipUTF8Validation=!!e.skipUTF8Validation,this[Kg]=void 0,this._bufferedBytes=0,this._buffers=[],this._headIndex=0,this._compressed=!1,this._payloadLength=0,this._mask=void 0,this._fragmented=0,this._masked=!1,this._fin=!1,this._opcode=0,this._totalPayloadLength=0,this._messageLength=0,this._numFragments=0,this._fragments=[],this._errored=!1,this._loop=!1,this._state=qt}_write(e,t,i){if(this._errored||this._opcode===8&&this._state===qt){i();return}if(this._maxBufferedChunks>0&&this._buffers.length>=this._maxBufferedChunks){i(this.createError(RangeError,"Too many buffered chunks",!1,1008,"WS_ERR_TOO_MANY_BUFFERED_PARTS"));return}this._bufferedBytes+=e.length,this._buffers.push(e),this.startLoop(i)}consume(e){this._bufferedBytes-=e;let t=this._buffers[this._headIndex];if(e===t.length){if(this._headIndex++,!this._fin&&!this._compressed&&this._state===Yi&&t.length!==t.buffer.byteLength){let s=Buffer.allocUnsafeSlow(e);return s.set(t),s}return t}if(e<t.length){if(this._buffers[this._headIndex]=new Xs(t.buffer,t.byteOffset+e,t.length-e),!this._fin&&!this._compressed&&this._state===Yi){let s=Buffer.allocUnsafeSlow(e);return s.set(new Uint8Array(t.buffer,t.byteOffset,e)),s}return new Xs(t.buffer,t.byteOffset,e)}let i;!this._fin&&!this._compressed&&this._state===Yi?i=Buffer.allocUnsafeSlow(e):i=Buffer.allocUnsafe(e);do{let s=this._buffers[this._headIndex],r=i.length-e;e>=s.length?(i.set(s,r),this._headIndex++):(i.set(new Uint8Array(s.buffer,s.byteOffset,e),r),this._buffers[this._headIndex]=new Xs(s.buffer,s.byteOffset+e,s.length-e)),e-=s.length}while(e>0);return i}flushConsumedBuffers(){this._headIndex!==0&&(this._buffers.splice(0,this._headIndex),this._headIndex=0)}startLoop(e){this._loop=!0;do switch(this._state){case qt:this.getInfo(e);break;case $h:this.getPayloadLength16(e);break;case Kh:this.getPayloadLength64(e);break;case jh:this.getMask();break;case Yi:this.getData(e);break;case Da:case qr:this.flushConsumedBuffers(),this._loop=!1;return}while(this._loop);this.flushConsumedBuffers(),this._errored||e()}getInfo(e){if(this._bufferedBytes<2){this._loop=!1;return}let t=this._buffers[this._headIndex];if(t.length>2?(this._bufferedBytes-=2,this._buffers[this._headIndex]=new Xs(t.buffer,t.byteOffset+2,t.length-2)):t=this.consume(2),(t[0]&48)!==0){let s=this.createError(RangeError,"RSV2 and RSV3 must be clear",!0,1002,"WS_ERR_UNEXPECTED_RSV_2_3");e(s);return}let i=(t[0]&64)===64;if(i&&!this._extensions[Yh.extensionName]){let s=this.createError(RangeError,"RSV1 must be clear",!0,1002,"WS_ERR_UNEXPECTED_RSV_1");e(s);return}if(this._fin=(t[0]&128)===128,this._opcode=t[0]&15,this._payloadLength=t[1]&127,this._opcode===0){if(i){let s=this.createError(RangeError,"RSV1 must be clear",!0,1002,"WS_ERR_UNEXPECTED_RSV_1");e(s);return}if(!this._fragmented){let s=this.createError(RangeError,"invalid opcode 0",!0,1002,"WS_ERR_INVALID_OPCODE");e(s);return}this._opcode=this._fragmented}else if(this._opcode===1||this._opcode===2){if(this._fragmented){let s=this.createError(RangeError,`invalid opcode ${this._opcode}`,!0,1002,"WS_ERR_INVALID_OPCODE");e(s);return}this._compressed=i}else if(this._opcode>7&&this._opcode<11){if(!this._fin){let s=this.createError(RangeError,"FIN must be set",!0,1002,"WS_ERR_EXPECTED_FIN");e(s);return}if(i){let s=this.createError(RangeError,"RSV1 must be clear",!0,1002,"WS_ERR_UNEXPECTED_RSV_1");e(s);return}if(this._payloadLength>125||this._opcode===8&&this._payloadLength===1){let s=this.createError(RangeError,`invalid payload length ${this._payloadLength}`,!0,1002,"WS_ERR_INVALID_CONTROL_PAYLOAD_LENGTH");e(s);return}}else{let s=this.createError(RangeError,`invalid opcode ${this._opcode}`,!0,1002,"WS_ERR_INVALID_OPCODE");e(s);return}if(!this._fin&&!this._fragmented&&(this._fragmented=this._opcode),this._masked=(t[1]&128)===128,this._isServer){if(!this._masked){let s=this.createError(RangeError,"MASK must be set",!0,1002,"WS_ERR_EXPECTED_MASK");e(s);return}}else if(this._masked){let s=this.createError(RangeError,"MASK must be clear",!0,1002,"WS_ERR_UNEXPECTED_MASK");e(s);return}this._payloadLength===126?this._state=$h:this._payloadLength===127?this._state=Kh:this.haveLength(e)}getPayloadLength16(e){if(this._bufferedBytes<2){this._loop=!1;return}this._payloadLength=this.consume(2).readUInt16BE(0),this.haveLength(e)}getPayloadLength64(e){if(this._bufferedBytes<8){this._loop=!1;return}let t=this.consume(8),i=t.readUInt32BE(0);if(i>Math.pow(2,21)-1){let s=this.createError(RangeError,"Unsupported WebSocket frame: payload length > 2^53 - 1",!1,1009,"WS_ERR_UNSUPPORTED_DATA_PAYLOAD_LENGTH");e(s);return}this._payloadLength=i*Math.pow(2,32)+t.readUInt32BE(4),this.haveLength(e)}haveLength(e){if(this._payloadLength&&this._opcode<8&&(this._totalPayloadLength+=this._payloadLength,this._totalPayloadLength>this._maxPayload&&this._maxPayload>0)){let t=this.createError(RangeError,"Max payload size exceeded",!1,1009,"WS_ERR_UNSUPPORTED_MESSAGE_LENGTH");e(t);return}this._masked?this._state=jh:this._state=Yi}getMask(){if(this._bufferedBytes<4){this._loop=!1;return}this._mask=this.consume(4),this._state=Yi}getData(e){let t=Zh;if(this._payloadLength){if(this._bufferedBytes<this._payloadLength){this._loop=!1;return}t=this.consume(this._payloadLength),this._masked&&(this._mask[0]|this._mask[1]|this._mask[2]|this._mask[3])!==0&&Qg(t,this._mask)}if(this._mask=void 0,this._opcode>7){this.controlMessage(t,e);return}if(this._maxFragments>0&&++this._numFragments>this._maxFragments){let i=this.createError(RangeError,"Too many message fragments",!1,1008,"WS_ERR_TOO_MANY_BUFFERED_PARTS");e(i);return}if(this._compressed){this._state=Da,this.decompress(t,e);return}t.length&&(this._messageLength=this._totalPayloadLength,this._fragments.push(t)),this.dataMessage(e)}decompress(e,t){this._extensions[Yh.extensionName].decompress(e,this._fin,(s,r)=>{if(s)return t(s);if(r.length){if(this._messageLength+=r.length,this._messageLength>this._maxPayload&&this._maxPayload>0){let o=this.createError(RangeError,"Max payload size exceeded",!1,1009,"WS_ERR_UNSUPPORTED_MESSAGE_LENGTH");t(o);return}this._fragments.push(r)}this.dataMessage(t),this._state===qt&&this.startLoop(t)})}dataMessage(e){if(!this._fin){this._state=qt;return}let t=this._messageLength,i=this._fragments;if(this._totalPayloadLength=0,this._messageLength=0,this._fragmented=0,this._numFragments=0,this._fragments=[],this._opcode===2){let s;this._binaryType==="nodebuffer"?s=Na(i,t):this._binaryType==="arraybuffer"?s=jg(Na(i,t)):this._binaryType==="blob"?s=new Blob(i):s=i,this._allowSynchronousEvents?(this.emit("message",s,!0),this._state=qt):(this._state=qr,setImmediate(()=>{this.emit("message",s,!0),this._state=qt,this.startLoop(e)}))}else{let s=Na(i,t);if(!this._skipUTF8Validation&&!Jh(s)){let r=this.createError(Error,"invalid UTF-8 sequence",!0,1007,"WS_ERR_INVALID_UTF8");e(r);return}this._state===Da||this._allowSynchronousEvents?(this.emit("message",s,!1),this._state=qt):(this._state=qr,setImmediate(()=>{this.emit("message",s,!1),this._state=qt,this.startLoop(e)}))}}controlMessage(e,t){if(this._opcode===8){if(e.length===0)this._loop=!1,this.emit("conclude",1005,Zh),this.end();else{let i=e.readUInt16BE(0);if(!e0(i)){let r=this.createError(RangeError,`invalid status code ${i}`,!0,1002,"WS_ERR_INVALID_CLOSE_CODE");t(r);return}let s=new Xs(e.buffer,e.byteOffset+2,e.length-2);if(!this._skipUTF8Validation&&!Jh(s)){let r=this.createError(Error,"invalid UTF-8 sequence",!0,1007,"WS_ERR_INVALID_UTF8");t(r);return}this._loop=!1,this.emit("conclude",i,s),this.end()}this._state=qt;return}this._allowSynchronousEvents?(this.emit(this._opcode===9?"ping":"pong",e),this._state=qt):(this._state=qr,setImmediate(()=>{this.emit(this._opcode===9?"ping":"pong",e),this._state=qt,this.startLoop(t)}))}createError(e,t,i,s,r){this._loop=!1,this._errored=!0;let o=new e(i?`Invalid WebSocket frame: ${t}`:t);return Error.captureStackTrace(o,this.createError),o.code=r,o[$g]=s,o}};Qh.exports=Oa});var za=oe((_b,nu)=>{"use strict";var{Duplex:gb}=require("stream"),{randomFillSync:t0}=require("crypto"),{types:{isUint8Array:n0}}=require("util"),eu=qi(),{EMPTY_BUFFER:i0,kWebSocket:s0,NOOP:r0}=Mn(),{isBlob:Zi,isValidStatusCode:o0}=Xi(),{mask:tu,toBuffer:pi}=Gs(),Xt=Symbol("kByteLength"),a0=Buffer.alloc(4),Xr=8*1024,mi,Ji=Xr,Qt=0,l0=1,c0=2,Fa=class n{constructor(e,t,i){this._extensions=t||{},i&&(this._generateMask=i,this._maskBuffer=Buffer.alloc(4)),this._socket=e,this._firstFragment=!0,this._compress=!1,this._bufferedBytes=0,this._queue=[],this._state=Qt,this.onerror=r0,this[s0]=void 0}static frame(e,t){let i,s=!1,r=2,o=!1;t.mask&&(i=t.maskBuffer||a0,t.generateMask?t.generateMask(i):(Ji===Xr&&(mi===void 0&&(mi=Buffer.alloc(Xr)),t0(mi,0,Xr),Ji=0),i[0]=mi[Ji++],i[1]=mi[Ji++],i[2]=mi[Ji++],i[3]=mi[Ji++]),o=(i[0]|i[1]|i[2]|i[3])===0,r=6);let a;typeof e=="string"?(!t.mask||o)&&t[Xt]!==void 0?a=t[Xt]:(e=Buffer.from(e),a=e.length):(a=e.length,s=t.mask&&t.readOnly&&!o);let l=a;a>=65536?(r+=8,l=127):a>125&&(r+=2,l=126);let c=Buffer.allocUnsafe(s?a+r:r);return c[0]=t.fin?t.opcode|128:t.opcode,t.rsv1&&(c[0]|=64),c[1]=l,l===126?c.writeUInt16BE(a,2):l===127&&(c[2]=c[3]=0,c.writeUIntBE(a,4,6)),t.mask?(c[1]|=128,c[r-4]=i[0],c[r-3]=i[1],c[r-2]=i[2],c[r-1]=i[3],a?o?[c,e]:s?(tu(e,i,c,r,a),[c]):(tu(e,i,e,0,a),[c,e]):[c]):a?[c,e]:[c]}close(e,t,i,s){let r;if(e===void 0)r=i0;else{if(typeof e!="number"||!o0(e))throw new TypeError("First argument must be a valid error code number");if(t===void 0||!t.length)r=Buffer.allocUnsafe(2),r.writeUInt16BE(e,0);else{let a=Buffer.byteLength(t);if(a>123)throw new RangeError("The message must not be greater than 123 bytes");if(r=Buffer.allocUnsafe(2+a),r.writeUInt16BE(e,0),typeof t=="string")r.write(t,2);else if(n0(t))r.set(t,2);else throw new TypeError("Second argument must be a string or a Uint8Array")}}let o={[Xt]:r.length,fin:!0,generateMask:this._generateMask,mask:i,maskBuffer:this._maskBuffer,opcode:8,readOnly:!1,rsv1:!1};this._state!==Qt?this.enqueue([this.dispatch,r,!1,o,s]):this.sendFrame(n.frame(r,o),s)}ping(e,t,i){let s,r;if(typeof e=="string"?(s=Buffer.byteLength(e),r=!1):Zi(e)?(s=e.size,r=!1):(e=pi(e),s=e.length,r=pi.readOnly),s>125)throw new RangeError("The data size must not be greater than 125 bytes");let o={[Xt]:s,fin:!0,generateMask:this._generateMask,mask:t,maskBuffer:this._maskBuffer,opcode:9,readOnly:r,rsv1:!1};Zi(e)?this._state!==Qt?this.enqueue([this.getBlobData,e,!1,o,i]):this.getBlobData(e,!1,o,i):this._state!==Qt?this.enqueue([this.dispatch,e,!1,o,i]):this.sendFrame(n.frame(e,o),i)}pong(e,t,i){let s,r;if(typeof e=="string"?(s=Buffer.byteLength(e),r=!1):Zi(e)?(s=e.size,r=!1):(e=pi(e),s=e.length,r=pi.readOnly),s>125)throw new RangeError("The data size must not be greater than 125 bytes");let o={[Xt]:s,fin:!0,generateMask:this._generateMask,mask:t,maskBuffer:this._maskBuffer,opcode:10,readOnly:r,rsv1:!1};Zi(e)?this._state!==Qt?this.enqueue([this.getBlobData,e,!1,o,i]):this.getBlobData(e,!1,o,i):this._state!==Qt?this.enqueue([this.dispatch,e,!1,o,i]):this.sendFrame(n.frame(e,o),i)}send(e,t,i){let s=this._extensions[eu.extensionName],r=t.binary?2:1,o=t.compress,a,l;typeof e=="string"?(a=Buffer.byteLength(e),l=!1):Zi(e)?(a=e.size,l=!1):(e=pi(e),a=e.length,l=pi.readOnly),this._firstFragment?(this._firstFragment=!1,o&&s&&s.params[s._isServer?"server_no_context_takeover":"client_no_context_takeover"]&&(o=a>=s._threshold),this._compress=o):(o=!1,r=0),t.fin&&(this._firstFragment=!0);let c={[Xt]:a,fin:t.fin,generateMask:this._generateMask,mask:t.mask,maskBuffer:this._maskBuffer,opcode:r,readOnly:l,rsv1:o};Zi(e)?this._state!==Qt?this.enqueue([this.getBlobData,e,this._compress,c,i]):this.getBlobData(e,this._compress,c,i):this._state!==Qt?this.enqueue([this.dispatch,e,this._compress,c,i]):this.dispatch(e,this._compress,c,i)}getBlobData(e,t,i,s){this._bufferedBytes+=i[Xt],this._state=c0,e.arrayBuffer().then(r=>{if(this._socket.destroyed){let a=new Error("The socket was closed while the blob was being read");process.nextTick(ka,this,a,s);return}this._bufferedBytes-=i[Xt];let o=pi(r);t?this.dispatch(o,t,i,s):(this._state=Qt,this.sendFrame(n.frame(o,i),s),this.dequeue())}).catch(r=>{process.nextTick(h0,this,r,s)})}dispatch(e,t,i,s){if(!t){this.sendFrame(n.frame(e,i),s);return}let r=this._extensions[eu.extensionName];this._bufferedBytes+=i[Xt],this._state=l0,r.compress(e,i.fin,(o,a)=>{if(this._socket.destroyed){let l=new Error("The socket was closed while data was being compressed");ka(this,l,s);return}this._bufferedBytes-=i[Xt],this._state=Qt,i.readOnly=!1,this.sendFrame(n.frame(a,i),s),this.dequeue()})}dequeue(){for(;this._state===Qt&&this._queue.length;){let e=this._queue.shift();this._bufferedBytes-=e[3][Xt],Reflect.apply(e[0],this,e.slice(1))}}enqueue(e){this._bufferedBytes+=e[3][Xt],this._queue.push(e)}sendFrame(e,t){e.length===2?(this._socket.cork(),this._socket.write(e[0]),this._socket.write(e[1],t),this._socket.uncork()):this._socket.write(e[0],t)}};nu.exports=Fa;function ka(n,e,t){typeof t=="function"&&t(e);for(let i=0;i<n._queue.length;i++){let s=n._queue[i],r=s[s.length-1];typeof r=="function"&&r(e)}}function h0(n,e,t){ka(n,e,t),n.onerror(e)}});var uu=oe((yb,hu)=>{"use strict";var{kForOnEventAttribute:Ys,kListener:Va}=Mn(),iu=Symbol("kCode"),su=Symbol("kData"),ru=Symbol("kError"),ou=Symbol("kMessage"),au=Symbol("kReason"),$i=Symbol("kTarget"),lu=Symbol("kType"),cu=Symbol("kWasClean"),wn=class{constructor(e){this[$i]=null,this[lu]=e}get target(){return this[$i]}get type(){return this[lu]}};Object.defineProperty(wn.prototype,"target",{enumerable:!0});Object.defineProperty(wn.prototype,"type",{enumerable:!0});var gi=class extends wn{constructor(e,t={}){super(e),this[iu]=t.code===void 0?0:t.code,this[au]=t.reason===void 0?"":t.reason,this[cu]=t.wasClean===void 0?!1:t.wasClean}get code(){return this[iu]}get reason(){return this[au]}get wasClean(){return this[cu]}};Object.defineProperty(gi.prototype,"code",{enumerable:!0});Object.defineProperty(gi.prototype,"reason",{enumerable:!0});Object.defineProperty(gi.prototype,"wasClean",{enumerable:!0});var Ki=class extends wn{constructor(e,t={}){super(e),this[ru]=t.error===void 0?null:t.error,this[ou]=t.message===void 0?"":t.message}get error(){return this[ru]}get message(){return this[ou]}};Object.defineProperty(Ki.prototype,"error",{enumerable:!0});Object.defineProperty(Ki.prototype,"message",{enumerable:!0});var Zs=class extends wn{constructor(e,t={}){super(e),this[su]=t.data===void 0?null:t.data}get data(){return this[su]}};Object.defineProperty(Zs.prototype,"data",{enumerable:!0});var u0={addEventListener(n,e,t={}){for(let s of this.listeners(n))if(!t[Ys]&&s[Va]===e&&!s[Ys])return;let i;if(n==="message")i=function(r,o){let a=new Zs("message",{data:o?r:r.toString()});a[$i]=this,Yr(e,this,a)};else if(n==="close")i=function(r,o){let a=new gi("close",{code:r,reason:o.toString(),wasClean:this._closeFrameReceived&&this._closeFrameSent});a[$i]=this,Yr(e,this,a)};else if(n==="error")i=function(r){let o=new Ki("error",{error:r,message:r.message});o[$i]=this,Yr(e,this,o)};else if(n==="open")i=function(){let r=new wn("open");r[$i]=this,Yr(e,this,r)};else return;i[Ys]=!!t[Ys],i[Va]=e,t.once?this.once(n,i):this.on(n,i)},removeEventListener(n,e){for(let t of this.listeners(n))if(t[Va]===e&&!t[Ys]){this.removeListener(n,t);break}}};hu.exports={CloseEvent:gi,ErrorEvent:Ki,Event:wn,EventTarget:u0,MessageEvent:Zs};function Yr(n,e,t){typeof n=="object"&&n.handleEvent?n.handleEvent.call(n,t):n.call(e,t)}});var Zr=oe((xb,fu)=>{"use strict";var{tokenChars:Js}=Xi();function un(n,e,t){n[e]===void 0?n[e]=[t]:n[e].push(t)}function f0(n){let e=Object.create(null),t=Object.create(null),i=!1,s=!1,r=!1,o,a,l=-1,c=-1,h=-1,u=0;for(;u<n.length;u++)if(c=n.charCodeAt(u),o===void 0)if(h===-1&&Js[c]===1)l===-1&&(l=u);else if(u!==0&&(c===32||c===9))h===-1&&l!==-1&&(h=u);else if(c===59||c===44){if(l===-1)throw new SyntaxError(`Unexpected character at index ${u}`);h===-1&&(h=u);let d=n.slice(l,h);c===44?(un(e,d,t),t=Object.create(null)):o=d,l=h=-1}else throw new SyntaxError(`Unexpected character at index ${u}`);else if(a===void 0)if(h===-1&&Js[c]===1)l===-1&&(l=u);else if(c===32||c===9)h===-1&&l!==-1&&(h=u);else if(c===59||c===44){if(l===-1)throw new SyntaxError(`Unexpected character at index ${u}`);h===-1&&(h=u),un(t,n.slice(l,h),!0),c===44&&(un(e,o,t),t=Object.create(null),o=void 0),l=h=-1}else if(c===61&&l!==-1&&h===-1)a=n.slice(l,u),l=h=-1;else throw new SyntaxError(`Unexpected character at index ${u}`);else if(s){if(Js[c]!==1)throw new SyntaxError(`Unexpected character at index ${u}`);l===-1?l=u:i||(i=!0),s=!1}else if(r)if(Js[c]===1)l===-1&&(l=u);else if(c===34&&l!==-1)r=!1,h=u;else if(c===92)s=!0;else throw new SyntaxError(`Unexpected character at index ${u}`);else if(c===34&&n.charCodeAt(u-1)===61)r=!0;else if(h===-1&&Js[c]===1)l===-1&&(l=u);else if(l!==-1&&(c===32||c===9))h===-1&&(h=u);else if(c===59||c===44){if(l===-1)throw new SyntaxError(`Unexpected character at index ${u}`);h===-1&&(h=u);let d=n.slice(l,h);i&&(d=d.replace(/\\/g,""),i=!1),un(t,a,d),c===44&&(un(e,o,t),t=Object.create(null),o=void 0),a=void 0,l=h=-1}else throw new SyntaxError(`Unexpected character at index ${u}`);if(l===-1||r||c===32||c===9)throw new SyntaxError("Unexpected end of input");h===-1&&(h=u);let f=n.slice(l,h);return o===void 0?un(e,f,t):(a===void 0?un(t,f,!0):i?un(t,a,f.replace(/\\/g,"")):un(t,a,f),un(e,o,t)),e}function d0(n){return Object.keys(n).map(e=>{let t=n[e];return Array.isArray(t)||(t=[t]),t.map(i=>[e].concat(Object.keys(i).map(s=>{let r=i[s];return Array.isArray(r)||(r=[r]),r.map(o=>o===!0?s:`${s}=${o}`).join("; ")})).join("; ")).join(", ")}).join(", ")}fu.exports={format:d0,parse:f0}});var Kr=oe((Sb,wu)=>{"use strict";var p0=require("events"),m0=require("https"),g0=require("http"),gu=require("net"),du=require("querystring"),_0=require("tls"),{randomBytes:y0,createHash:x0}=require("crypto"),{Duplex:vb,Readable:Mb}=require("stream"),{URL:Jr}=require("url"),Hn=qi(),v0=Ba(),M0=za(),{isBlob:S0}=Xi(),{BINARY_TYPES:pu,CLOSE_TIMEOUT:w0,EMPTY_BUFFER:$s,GUID:E0,kForOnEventAttribute:Ha,kListener:b0,kStatusCode:T0,kWebSocket:mt,NOOP:A0}=Mn(),{EventTarget:{addEventListener:C0,removeEventListener:R0}}=uu(),{format:P0,parse:L0}=Zr(),{toBuffer:I0}=Gs(),Ks=Symbol("kAborted"),Ga=[8,13],En=["CONNECTING","OPEN","CLOSING","CLOSED"],U0=/^[!#$%&'*+\-.0-9A-Z^_`|a-z~]+$/,Qe=class n extends p0{constructor(e,t,i){super(),this._binaryType=pu[0],this._closeCode=1006,this._closeFrameReceived=!1,this._closeFrameSent=!1,this._closeMessage=$s,this._closeTimer=null,this._errorEmitted=!1,this._extensions={},this._paused=!1,this._protocol="",this._readyState=n.CONNECTING,this._receiver=null,this._sender=null,this._socket=null,e!==null?(this._bufferedAmount=0,this._isServer=!1,this._redirects=0,t===void 0?!i||i.protocols===void 0?t=[]:Array.isArray(i.protocols)?t=i.protocols:t=[i.protocols]:Array.isArray(t)||(typeof t=="object"&&t!==null?(i=t,i.protocols===void 0?t=[]:Array.isArray(i.protocols)?t=i.protocols:t=[i.protocols]):t=[t]),i=_u(this,e,t,i)):this._isServer=!0,i.autoPong&&(this._autoPong=!0,this._autoPongComplete=()=>V0(this),this._pendingAutoPongs=0,this._maxPendingAutoPongs=i.maxPendingAutoPongs|0),this._closeTimeout=i.closeTimeout}get binaryType(){return this._binaryType}set binaryType(e){pu.includes(e)&&(this._binaryType=e,this._receiver&&(this._receiver._binaryType=e))}get bufferedAmount(){return this._socket?this._socket._writableState.length+this._sender._bufferedBytes:this._bufferedAmount}get extensions(){return Object.keys(this._extensions).join()}get isPaused(){return this._paused}get onclose(){return null}get onerror(){return null}get onopen(){return null}get onmessage(){return null}get protocol(){return this._protocol}get readyState(){return this._readyState}get url(){return this._url}setSocket(e,t,i){let s=new v0({allowSynchronousEvents:i.allowSynchronousEvents,binaryType:this.binaryType,extensions:this._extensions,isServer:this._isServer,maxBufferedChunks:i.maxBufferedChunks,maxFragments:i.maxFragments,maxPayload:i.maxPayload,skipUTF8Validation:i.skipUTF8Validation}),r=new M0(e,this._extensions,i.generateMask);this._receiver=s,this._sender=r,this._socket=e,s[mt]=this,r[mt]=this,e[mt]=this,s.on("conclude",O0),s.on("drain",B0),s.on("error",F0),s.on("message",k0),s.on("ping",z0),s.on("pong",H0),r.onerror=G0,e.setTimeout&&e.setTimeout(0),e.setNoDelay&&e.setNoDelay(),t.length>0&&e.unshift(t),e.on("close",vu),e.on("data",$r),e.on("end",Mu),e.on("error",Su),this._readyState=n.OPEN,this.emit("open")}emitClose(){if(!this._socket){this._readyState=n.CLOSED,this.emit("close",this._closeCode,this._closeMessage);return}this._extensions[Hn.extensionName]&&this._extensions[Hn.extensionName].cleanup(),this._receiver.removeAllListeners(),this._readyState=n.CLOSED,this.emit("close",this._closeCode,this._closeMessage)}close(e,t){if(this.readyState!==n.CLOSED){if(this.readyState===n.CONNECTING){Dt(this,this._req,"WebSocket was closed before the connection was established");return}if(this.readyState===n.CLOSING){this._closeFrameSent&&(this._closeFrameReceived||this._receiver._writableState.errorEmitted)&&this._socket.end();return}this._sender.close(e,t,!this._isServer,i=>{i||(this._closeFrameSent=!0,(this._closeFrameReceived||this._receiver._writableState.errorEmitted)&&this._socket.end())}),this._readyState=n.CLOSING,xu(this)}}pause(){this.readyState===n.CONNECTING||this.readyState===n.CLOSED||(this._paused=!0,this._socket.pause())}ping(e,t,i){if(this.readyState===n.CONNECTING)throw new Error("WebSocket is not open: readyState 0 (CONNECTING)");if(typeof e=="function"?(i=e,e=t=void 0):typeof t=="function"&&(i=t,t=void 0),typeof e=="number"&&(e=e.toString()),this.readyState!==n.OPEN){Wa(this,e,i);return}t===void 0&&(t=!this._isServer),this._sender.ping(e||$s,t,i)}pong(e,t,i){if(this.readyState===n.CONNECTING)throw new Error("WebSocket is not open: readyState 0 (CONNECTING)");if(typeof e=="function"?(i=e,e=t=void 0):typeof t=="function"&&(i=t,t=void 0),typeof e=="number"&&(e=e.toString()),this.readyState!==n.OPEN){Wa(this,e,i);return}t===void 0&&(t=!this._isServer),this._sender.pong(e||$s,t,i)}resume(){this.readyState===n.CONNECTING||this.readyState===n.CLOSED||(this._paused=!1,this._receiver._writableState.needDrain||this._socket.resume())}send(e,t,i){if(this.readyState===n.CONNECTING)throw new Error("WebSocket is not open: readyState 0 (CONNECTING)");if(typeof t=="function"&&(i=t,t={}),typeof e=="number"&&(e=e.toString()),this.readyState!==n.OPEN){Wa(this,e,i);return}let s={binary:typeof e!="string",mask:!this._isServer,compress:!0,fin:!0,...t};this._extensions[Hn.extensionName]||(s.compress=!1),this._sender.send(e||$s,s,i)}terminate(){if(this.readyState!==n.CLOSED){if(this.readyState===n.CONNECTING){Dt(this,this._req,"WebSocket was closed before the connection was established");return}this._socket&&(this._readyState=n.CLOSING,this._socket.destroy())}}};Object.defineProperty(Qe,"CONNECTING",{enumerable:!0,value:En.indexOf("CONNECTING")});Object.defineProperty(Qe.prototype,"CONNECTING",{enumerable:!0,value:En.indexOf("CONNECTING")});Object.defineProperty(Qe,"OPEN",{enumerable:!0,value:En.indexOf("OPEN")});Object.defineProperty(Qe.prototype,"OPEN",{enumerable:!0,value:En.indexOf("OPEN")});Object.defineProperty(Qe,"CLOSING",{enumerable:!0,value:En.indexOf("CLOSING")});Object.defineProperty(Qe.prototype,"CLOSING",{enumerable:!0,value:En.indexOf("CLOSING")});Object.defineProperty(Qe,"CLOSED",{enumerable:!0,value:En.indexOf("CLOSED")});Object.defineProperty(Qe.prototype,"CLOSED",{enumerable:!0,value:En.indexOf("CLOSED")});["binaryType","bufferedAmount","extensions","isPaused","protocol","readyState","url"].forEach(n=>{Object.defineProperty(Qe.prototype,n,{enumerable:!0})});["open","error","close","message"].forEach(n=>{Object.defineProperty(Qe.prototype,`on${n}`,{enumerable:!0,get(){for(let e of this.listeners(n))if(e[Ha])return e[b0];return null},set(e){for(let t of this.listeners(n))if(t[Ha]){this.removeListener(n,t);break}typeof e=="function"&&this.addEventListener(n,e,{[Ha]:!0})}})});Qe.prototype.addEventListener=C0;Qe.prototype.removeEventListener=R0;wu.exports=Qe;function _u(n,e,t,i){let s={allowSynchronousEvents:!0,autoPong:!0,closeTimeout:w0,protocolVersion:Ga[1],maxBufferedChunks:262144,maxFragments:16384,maxPayload:104857600,maxPendingAutoPongs:60,skipUTF8Validation:!1,perMessageDeflate:!0,followRedirects:!1,maxRedirects:10,...i,socketPath:void 0,hostname:void 0,protocol:void 0,protocols:void 0,timeout:void 0,method:"GET",host:void 0,path:void 0,port:void 0};if(!Ga.includes(s.protocolVersion))throw new RangeError(`Unsupported protocol version: ${s.protocolVersion} (supported versions: ${Ga.join(", ")})`);let r;if(e instanceof Jr)r=e;else try{r=new Jr(e)}catch{throw new SyntaxError(`Invalid URL: ${e}`)}(r.protocol==="http:"||r.protocol==="https:")&&(r=new Jr(r),r.protocol=r.protocol==="http:"?"ws:":"wss:"),n._url=r.href;let o=r.protocol==="wss:",a=r.protocol==="ws+unix:",l;if(r.protocol!=="ws:"&&!o&&!a?l=`The URL's protocol must be one of "ws:", "wss:", "http:", "https:", or "ws+unix:"`:a&&!r.pathname?l="The URL's pathname is empty":r.hash&&(l="The URL contains a fragment identifier"),l){let _=new SyntaxError(l);if(n._redirects===0)throw _;js(n,_);return}let c=o?443:80,h=y0(16).toString("base64"),u=o?m0.request:g0.request,f=new Set,d;if(s.createConnection=s.createConnection||(o?D0:N0),s.defaultPort=s.defaultPort||c,s.port=r.port||c,s.host=r.hostname.startsWith("[")?r.hostname.slice(1,-1):r.hostname,s.headers={...s.headers,"Sec-WebSocket-Version":s.protocolVersion,"Sec-WebSocket-Key":h,Connection:"Upgrade",Upgrade:"websocket"},s.path=r.pathname+r.search,s.timeout=s.handshakeTimeout,s.perMessageDeflate&&(d=new Hn({...s.perMessageDeflate,isServer:!1,maxPayload:s.maxPayload}),s.headers["Sec-WebSocket-Extensions"]=P0({[Hn.extensionName]:d.offer()})),t.length){for(let _ of t){if(typeof _!="string"||!U0.test(_)||f.has(_))throw new SyntaxError("An invalid or duplicated subprotocol was specified");f.add(_)}s.headers["Sec-WebSocket-Protocol"]=t.join(",")}if(s.origin&&(s.protocolVersion<13?s.headers["Sec-WebSocket-Origin"]=s.origin:s.headers.Origin=s.origin),r.username||r.password){let _=du.unescape(r.username),m=du.unescape(r.password);s.auth=`${_}:${m}`}if(a){let _=s.path.indexOf(":");_===-1?(s.socketPath=s.path,s.path=""):(s.socketPath=s.path.slice(0,_),s.path=s.path.slice(_+1))}let g;if(s.followRedirects){if(n._redirects===0){n._originalIpc=a,n._originalSecure=o,n._originalHostOrSocketPath=a?s.socketPath:r.host;let _=i&&i.headers;if(i={...i,headers:{}},_)for(let[m,p]of Object.entries(_))i.headers[m.toLowerCase()]=p}else if(n.listenerCount("redirect")===0){let _=a?n._originalIpc?s.socketPath===n._originalHostOrSocketPath:!1:n._originalIpc?!1:r.host===n._originalHostOrSocketPath;(!_||n._originalSecure&&!o)&&(delete s.headers.authorization,delete s.headers.cookie,_||delete s.headers.host,s.auth=void 0)}s.auth&&!i.headers.authorization&&(i.headers.authorization="Basic "+Buffer.from(s.auth).toString("base64"));try{g=n._req=u(s)}catch(_){if(n._redirects===0)throw _;js(n,_);return}n._redirects&&n.emit("redirect",n.url,g)}else g=n._req=u(s);return s.timeout&&g.on("timeout",()=>{Dt(n,g,"Opening handshake has timed out")}),g.on("error",_=>{g===null||g[Ks]||(g=n._req=null,js(n,_))}),g.on("information",_=>{g[Ks]||Dt(n,g,`Unexpected server response: ${_.statusCode}`)}),g.on("response",_=>{if(g[Ks])return;let m=_.headers.location,p=_.statusCode;if(m&&s.followRedirects&&p>=300&&p<400){if(++n._redirects>s.maxRedirects){Dt(n,g,"Maximum redirects exceeded");return}g.abort();let E;try{E=new Jr(m,e)}catch{let b=new SyntaxError(`Invalid URL: ${m}`);js(n,b);return}_u(n,E,t,i)}else n.emit("unexpected-response",g,_)||Dt(n,g,`Unexpected server response: ${_.statusCode}`)}),g.on("upgrade",(_,m,p)=>{if(g[Ks]||(n.emit("upgrade",_),n.readyState!==Qe.CONNECTING))return;g=n._req=null;let E=_.headers.upgrade;if(E===void 0||E.toLowerCase()!=="websocket"){Dt(n,m,"Invalid Upgrade header");return}let x=x0("sha1").update(h+E0).digest("base64");if(_.headers["sec-websocket-accept"]!==x){Dt(n,m,"Invalid Sec-WebSocket-Accept header");return}let b=_.headers["sec-websocket-protocol"],P;if(b!==void 0?f.size?f.has(b)||(P="Server sent an invalid subprotocol"):P="Server sent a subprotocol but none was requested":f.size&&(P="Server sent no subprotocol"),P){Dt(n,m,P);return}b&&(n._protocol=b);let A=_.headers["sec-websocket-extensions"];if(A!==void 0){if(!d){Dt(n,m,"Server sent a Sec-WebSocket-Extensions header but no extension was requested");return}let T;try{T=L0(A)}catch{Dt(n,m,"Invalid Sec-WebSocket-Extensions header");return}let W=Object.keys(T);if(W.length!==1||W[0]!==Hn.extensionName){Dt(n,m,"Server indicated an extension that was not requested");return}try{d.accept(T[Hn.extensionName])}catch{Dt(n,m,"Invalid Sec-WebSocket-Extensions header");return}n._extensions[Hn.extensionName]=d}n.setSocket(m,p,{allowSynchronousEvents:s.allowSynchronousEvents,generateMask:s.generateMask,maxBufferedChunks:s.maxBufferedChunks,maxFragments:s.maxFragments,maxPayload:s.maxPayload,skipUTF8Validation:s.skipUTF8Validation})}),s.finishRequest?s.finishRequest(g,n):g.end(),s}function js(n,e){n._readyState=Qe.CLOSING,n._errorEmitted=!0,n.emit("error",e),n.emitClose()}function N0(n){return n.path=n.socketPath,gu.connect(n)}function D0(n){return n.path=void 0,!n.servername&&n.servername!==""&&(n.servername=gu.isIP(n.host)?"":n.host),_0.connect(n)}function Dt(n,e,t){n._readyState=Qe.CLOSING;let i=new Error(t);Error.captureStackTrace(i,Dt),e.setHeader?(e[Ks]=!0,e.abort(),e.socket&&!e.socket.destroyed&&e.socket.destroy(),process.nextTick(js,n,i)):(e.destroy(i),e.once("error",n.emit.bind(n,"error")),e.once("close",n.emitClose.bind(n)))}function Wa(n,e,t){if(e){let i=S0(e)?e.size:I0(e).length;n._socket?n._sender._bufferedBytes+=i:n._bufferedAmount+=i}if(t){let i=new Error(`WebSocket is not open: readyState ${n.readyState} (${En[n.readyState]})`);process.nextTick(t,i)}}function O0(n,e){let t=this[mt];t._closeFrameReceived=!0,t._closeCode=n,e.length===0?t._closeMessage=$s:(t._closeMessage=Buffer.allocUnsafeSlow(e.length),t._closeMessage.set(e)),t._socket[mt]!==void 0&&(t._socket.removeListener("data",$r),process.nextTick(yu,t._socket),n===1005?t.close():t.close(n,e))}function B0(){let n=this[mt];n.isPaused||n._socket.resume()}function F0(n){let e=this[mt];e._socket[mt]!==void 0&&(e._socket.removeListener("data",$r),process.nextTick(yu,e._socket),e.close(n[T0])),e._errorEmitted||(e._errorEmitted=!0,e.emit("error",n))}function mu(){this[mt].emitClose()}function k0(n,e){this[mt].emit("message",n,e)}function z0(n){let e=this[mt];e._autoPong&&e.readyState===Qe.OPEN&&(e._maxPendingAutoPongs>0&&e._pendingAutoPongs>=e._maxPendingAutoPongs?e.terminate():(e._pendingAutoPongs++,e.pong(n,!this._isServer,e._autoPongComplete))),e.emit("ping",n)}function V0(n){n._pendingAutoPongs--}function H0(n){this[mt].emit("pong",n)}function yu(n){n.resume()}function G0(n){let e=this[mt];e.readyState!==Qe.CLOSED&&(e.readyState===Qe.OPEN&&(e._readyState=Qe.CLOSING,xu(e)),this._socket.end(),e._errorEmitted||(e._errorEmitted=!0,e.emit("error",n)))}function xu(n){n._closeTimer=setTimeout(n._socket.destroy.bind(n._socket),n._closeTimeout)}function vu(){let n=this[mt];if(this.removeListener("close",vu),this.removeListener("data",$r),this.removeListener("end",Mu),n._readyState=Qe.CLOSING,!this._readableState.endEmitted&&!n._closeFrameReceived&&!n._receiver._writableState.errorEmitted&&this._readableState.length!==0){let e=this.read(this._readableState.length);n._receiver.write(e)}n._receiver.end(),this[mt]=void 0,clearTimeout(n._closeTimer),n._receiver._writableState.finished||n._receiver._writableState.errorEmitted?n.emitClose():(n._receiver.on("error",mu),n._receiver.on("finish",mu))}function $r(n){this[mt]._receiver.write(n)||this.pause()}function Mu(){let n=this[mt];n._readyState=Qe.CLOSING,n._receiver.end(),this.end()}function Su(){let n=this[mt];this.removeListener("error",Su),this.on("error",A0),n&&(n._readyState=Qe.CLOSING,this.destroy())}});var Au=oe((Eb,Tu)=>{"use strict";var wb=Kr(),{Duplex:W0}=require("stream");function Eu(n){n.emit("close")}function q0(){!this.destroyed&&this._writableState.finished&&this.destroy()}function bu(n){this.removeListener("error",bu),this.destroy(),this.listenerCount("error")===0&&this.emit("error",n)}function X0(n,e){let t=!0,i=new W0({...e,autoDestroy:!1,emitClose:!1,objectMode:!1,writableObjectMode:!1});return n.on("message",function(r,o){let a=!o&&i._readableState.objectMode?r.toString():r;i.push(a)||n.pause()}),n.once("error",function(r){i.destroyed||(t=!1,i.destroy(r))}),n.once("close",function(){i.destroyed||i.push(null)}),i._destroy=function(s,r){if(n.readyState===n.CLOSED){r(s),process.nextTick(Eu,i);return}let o=!1;n.once("error",function(l){o=!0,r(l)}),n.once("close",function(){o||r(s),process.nextTick(Eu,i)}),t&&n.terminate()},i._final=function(s){if(n.readyState===n.CONNECTING){n.once("open",function(){i._final(s)});return}n._socket!==null&&(n._socket._writableState.finished?(s(),i._readableState.endEmitted&&i.destroy()):(n._socket.once("finish",function(){s()}),n.close()))},i._read=function(){n.isPaused&&n.resume()},i._write=function(s,r,o){if(n.readyState===n.CONNECTING){n.once("open",function(){i._write(s,r,o)});return}n.send(s,o)},i.on("end",q0),i.on("error",bu),i}Tu.exports=X0});var qa=oe((bb,Cu)=>{"use strict";var{tokenChars:Y0}=Xi();function Z0(n){let e=new Set,t=-1,i=-1,s=0;for(s;s<n.length;s++){let o=n.charCodeAt(s);if(i===-1&&Y0[o]===1)t===-1&&(t=s);else if(s!==0&&(o===32||o===9))i===-1&&t!==-1&&(i=s);else if(o===44){if(t===-1)throw new SyntaxError(`Unexpected character at index ${s}`);i===-1&&(i=s);let a=n.slice(t,i);if(e.has(a))throw new SyntaxError(`The "${a}" subprotocol is duplicated`);e.add(a),t=i=-1}else throw new SyntaxError(`Unexpected character at index ${s}`)}if(t===-1||i!==-1)throw new SyntaxError("Unexpected end of input");let r=n.slice(t,s);if(e.has(r))throw new SyntaxError(`The "${r}" subprotocol is duplicated`);return e.add(r),e}Cu.exports={parse:Z0}});var Du=oe((Ab,Nu)=>{"use strict";var J0=require("events"),jr=require("http"),{Duplex:Tb}=require("stream"),{createHash:$0}=require("crypto"),Ru=Zr(),_i=qi(),K0=qa(),j0=Kr(),{CLOSE_TIMEOUT:Q0,GUID:e_,kWebSocket:t_}=Mn(),n_=/^[+/0-9A-Za-z]{22}==$/,Pu=0,Lu=1,Uu=2,Xa=class extends J0{constructor(e,t){if(super(),e={allowSynchronousEvents:!0,autoPong:!0,maxBufferedChunks:256*1024,maxFragments:16*1024,maxPayload:100*1024*1024,maxPendingAutoPongs:60,skipUTF8Validation:!1,perMessageDeflate:!1,handleProtocols:null,clientTracking:!0,closeTimeout:Q0,verifyClient:null,noServer:!1,backlog:null,server:null,host:null,path:null,port:null,WebSocket:j0,...e},e.port==null&&!e.server&&!e.noServer||e.port!=null&&(e.server||e.noServer)||e.server&&e.noServer)throw new TypeError('One and only one of the "port", "server", or "noServer" options must be specified');if(e.port!=null?(this._server=jr.createServer((i,s)=>{let r=jr.STATUS_CODES[426];s.writeHead(426,{Connection:"Upgrade","Content-Length":r.length,"Content-Type":"text/plain",Upgrade:"websocket"}),s.end(r)}),this._server.listen(e.port,e.host,e.backlog,t)):e.server&&(this._server=e.server),this._server){let i=this.emit.bind(this,"connection");this._removeListeners=i_(this._server,{listening:this.emit.bind(this,"listening"),error:this.emit.bind(this,"error"),upgrade:(s,r,o)=>{this.handleUpgrade(s,r,o,i)}})}e.perMessageDeflate===!0&&(e.perMessageDeflate={}),e.clientTracking&&(this.clients=new Set,this._shouldEmitClose=!1),this.options=e,this._state=Pu}address(){if(this.options.noServer)throw new Error('The server is operating in "noServer" mode');return this._server?this._server.address():null}close(e){if(this._state===Uu){e&&this.once("close",()=>{e(new Error("The server is not running"))}),process.nextTick(Qs,this);return}if(e&&this.once("close",e),this._state!==Lu)if(this._state=Lu,this.options.noServer||this.options.server)this._server&&(this._removeListeners(),this._removeListeners=this._server=null),this.clients?this.clients.size?this._shouldEmitClose=!0:process.nextTick(Qs,this):process.nextTick(Qs,this);else{let t=this._server;this._removeListeners(),this._removeListeners=this._server=null,t.close(()=>{Qs(this)})}}shouldHandle(e){if(this.options.path){let t=e.url.indexOf("?");if((t!==-1?e.url.slice(0,t):e.url)!==this.options.path)return!1}return!0}handleUpgrade(e,t,i,s){t.on("error",Iu);let r=e.headers["sec-websocket-key"],o=e.headers.upgrade,a=e.headers["sec-websocket-version"];if(e.method!=="GET"){yi(this,e,t,405,"Invalid HTTP method",{Allow:"GET"});return}if(o===void 0||o.toLowerCase()!=="websocket"){yi(this,e,t,400,"Invalid Upgrade header");return}if(r===void 0||!n_.test(r)){yi(this,e,t,400,"Missing or invalid Sec-WebSocket-Key header");return}if(a!=="13"&&a!=="8"){yi(this,e,t,400,"Missing or invalid Sec-WebSocket-Version header",{"Sec-WebSocket-Version":"13, 8"});return}if(!this.shouldHandle(e)){er(t,400);return}let l=e.headers["sec-websocket-protocol"],c=new Set;if(l!==void 0)try{c=K0.parse(l)}catch{yi(this,e,t,400,"Invalid Sec-WebSocket-Protocol header");return}let h=e.headers["sec-websocket-extensions"],u={};if(this.options.perMessageDeflate&&h!==void 0){let f=new _i({...this.options.perMessageDeflate,isServer:!0,maxPayload:this.options.maxPayload});try{let d=Ru.parse(h);d[_i.extensionName]&&(f.accept(d[_i.extensionName]),u[_i.extensionName]=f)}catch{yi(this,e,t,400,"Invalid or unacceptable Sec-WebSocket-Extensions header");return}}if(this.options.verifyClient){let f={origin:e.headers[`${a==="8"?"sec-websocket-origin":"origin"}`],secure:!!(e.socket.authorized||e.socket.encrypted),req:e};if(this.options.verifyClient.length===2){this.options.verifyClient(f,(d,g,_,m)=>{if(!d)return er(t,g||401,_,m);this.completeUpgrade(u,r,c,e,t,i,s)});return}if(!this.options.verifyClient(f))return er(t,401)}this.completeUpgrade(u,r,c,e,t,i,s)}completeUpgrade(e,t,i,s,r,o,a){if(!r.readable||!r.writable)return r.destroy();if(r[t_])throw new Error("server.handleUpgrade() was called more than once with the same socket, possibly due to a misconfiguration");if(this._state>Pu)return er(r,503);let c=["HTTP/1.1 101 Switching Protocols","Upgrade: websocket","Connection: Upgrade",`Sec-WebSocket-Accept: ${$0("sha1").update(t+e_).digest("base64")}`],h=new this.options.WebSocket(null,void 0,this.options);if(i.size){let u=this.options.handleProtocols?this.options.handleProtocols(i,s):i.values().next().value;u&&(c.push(`Sec-WebSocket-Protocol: ${u}`),h._protocol=u)}if(e[_i.extensionName]){let u=e[_i.extensionName].params,f=Ru.format({[_i.extensionName]:[u]});c.push(`Sec-WebSocket-Extensions: ${f}`),h._extensions=e}this.emit("headers",c,s),r.write(c.concat(`\r
`).join(`\r
`)),r.removeListener("error",Iu),h.setSocket(r,o,{allowSynchronousEvents:this.options.allowSynchronousEvents,maxBufferedChunks:this.options.maxBufferedChunks,maxFragments:this.options.maxFragments,maxPayload:this.options.maxPayload,skipUTF8Validation:this.options.skipUTF8Validation}),this.clients&&(this.clients.add(h),h.on("close",()=>{this.clients.delete(h),this._shouldEmitClose&&!this.clients.size&&process.nextTick(Qs,this)})),a(h,s)}};Nu.exports=Xa;function i_(n,e){for(let t of Object.keys(e))n.on(t,e[t]);return function(){for(let i of Object.keys(e))n.removeListener(i,e[i])}}function Qs(n){n._state=Uu,n.emit("close")}function Iu(){this.destroy()}function er(n,e,t,i){t=t||jr.STATUS_CODES[e],i={Connection:"close","Content-Type":"text/html","Content-Length":Buffer.byteLength(t),...i},n.once("finish",n.destroy),n.end(`HTTP/1.1 ${e} ${jr.STATUS_CODES[e]}\r
`+Object.keys(i).map(s=>`${s}: ${i[s]}`).join(`\r
`)+`\r
\r
`+t)}function yi(n,e,t,i,s,r){if(n.listenerCount("wsClientError")){let o=new Error(s);Error.captureStackTrace(o,yi),n.emit("wsClientError",o,t,e)}else er(t,i,s,r)}});var Za=oe((Rb,Ou)=>{Ou.exports=function(){return typeof Promise=="function"&&Promise.prototype&&Promise.prototype.then}});var Gn=oe(xi=>{var Ja,u_=[0,26,44,70,100,134,172,196,242,292,346,404,466,532,581,655,733,815,901,991,1085,1156,1258,1364,1474,1588,1706,1828,1921,2051,2185,2323,2465,2611,2761,2876,3034,3196,3362,3532,3706];xi.getSymbolSize=function(e){if(!e)throw new Error('"version" cannot be null or undefined');if(e<1||e>40)throw new Error('"version" should be in range from 1 to 40');return e*4+17};xi.getSymbolTotalCodewords=function(e){return u_[e]};xi.getBCHDigit=function(n){let e=0;for(;n!==0;)e++,n>>>=1;return e};xi.setToSJISFunction=function(e){if(typeof e!="function")throw new Error('"toSJISFunc" is not a valid function.');Ja=e};xi.isKanjiModeEnabled=function(){return typeof Ja<"u"};xi.toSJIS=function(e){return Ja(e)}});var Qr=oe(Yt=>{Yt.L={bit:1};Yt.M={bit:0};Yt.Q={bit:3};Yt.H={bit:2};function f_(n){if(typeof n!="string")throw new Error("Param is not a string");switch(n.toLowerCase()){case"l":case"low":return Yt.L;case"m":case"medium":return Yt.M;case"q":case"quartile":return Yt.Q;case"h":case"high":return Yt.H;default:throw new Error("Unknown EC Level: "+n)}}Yt.isValid=function(e){return e&&typeof e.bit<"u"&&e.bit>=0&&e.bit<4};Yt.from=function(e,t){if(Yt.isValid(e))return e;try{return f_(e)}catch{return t}}});var ku=oe((Ib,Fu)=>{function Bu(){this.buffer=[],this.length=0}Bu.prototype={get:function(n){let e=Math.floor(n/8);return(this.buffer[e]>>>7-n%8&1)===1},put:function(n,e){for(let t=0;t<e;t++)this.putBit((n>>>e-t-1&1)===1)},getLengthInBits:function(){return this.length},putBit:function(n){let e=Math.floor(this.length/8);this.buffer.length<=e&&this.buffer.push(0),n&&(this.buffer[e]|=128>>>this.length%8),this.length++}};Fu.exports=Bu});var Vu=oe((Ub,zu)=>{function tr(n){if(!n||n<1)throw new Error("BitMatrix size must be defined and greater than 0");this.size=n,this.data=new Uint8Array(n*n),this.reservedBit=new Uint8Array(n*n)}tr.prototype.set=function(n,e,t,i){let s=n*this.size+e;this.data[s]=t,i&&(this.reservedBit[s]=!0)};tr.prototype.get=function(n,e){return this.data[n*this.size+e]};tr.prototype.xor=function(n,e,t){this.data[n*this.size+e]^=t};tr.prototype.isReserved=function(n,e){return this.reservedBit[n*this.size+e]};zu.exports=tr});var Hu=oe(eo=>{var d_=Gn().getSymbolSize;eo.getRowColCoords=function(e){if(e===1)return[];let t=Math.floor(e/7)+2,i=d_(e),s=i===145?26:Math.ceil((i-13)/(2*t-2))*2,r=[i-7];for(let o=1;o<t-1;o++)r[o]=r[o-1]-s;return r.push(6),r.reverse()};eo.getPositions=function(e){let t=[],i=eo.getRowColCoords(e),s=i.length;for(let r=0;r<s;r++)for(let o=0;o<s;o++)r===0&&o===0||r===0&&o===s-1||r===s-1&&o===0||t.push([i[r],i[o]]);return t}});var qu=oe(Wu=>{var p_=Gn().getSymbolSize,Gu=7;Wu.getPositions=function(e){let t=p_(e);return[[0,0],[t-Gu,0],[0,t-Gu]]}});var Xu=oe(je=>{je.Patterns={PATTERN000:0,PATTERN001:1,PATTERN010:2,PATTERN011:3,PATTERN100:4,PATTERN101:5,PATTERN110:6,PATTERN111:7};var vi={N1:3,N2:3,N3:40,N4:10};je.isValid=function(e){return e!=null&&e!==""&&!isNaN(e)&&e>=0&&e<=7};je.from=function(e){return je.isValid(e)?parseInt(e,10):void 0};je.getPenaltyN1=function(e){let t=e.size,i=0,s=0,r=0,o=null,a=null;for(let l=0;l<t;l++){s=r=0,o=a=null;for(let c=0;c<t;c++){let h=e.get(l,c);h===o?s++:(s>=5&&(i+=vi.N1+(s-5)),o=h,s=1),h=e.get(c,l),h===a?r++:(r>=5&&(i+=vi.N1+(r-5)),a=h,r=1)}s>=5&&(i+=vi.N1+(s-5)),r>=5&&(i+=vi.N1+(r-5))}return i};je.getPenaltyN2=function(e){let t=e.size,i=0;for(let s=0;s<t-1;s++)for(let r=0;r<t-1;r++){let o=e.get(s,r)+e.get(s,r+1)+e.get(s+1,r)+e.get(s+1,r+1);(o===4||o===0)&&i++}return i*vi.N2};je.getPenaltyN3=function(e){let t=e.size,i=0,s=0,r=0;for(let o=0;o<t;o++){s=r=0;for(let a=0;a<t;a++)s=s<<1&2047|e.get(o,a),a>=10&&(s===1488||s===93)&&i++,r=r<<1&2047|e.get(a,o),a>=10&&(r===1488||r===93)&&i++}return i*vi.N3};je.getPenaltyN4=function(e){let t=0,i=e.data.length;for(let r=0;r<i;r++)t+=e.data[r];return Math.abs(Math.ceil(t*100/i/5)-10)*vi.N4};function m_(n,e,t){switch(n){case je.Patterns.PATTERN000:return(e+t)%2===0;case je.Patterns.PATTERN001:return e%2===0;case je.Patterns.PATTERN010:return t%3===0;case je.Patterns.PATTERN011:return(e+t)%3===0;case je.Patterns.PATTERN100:return(Math.floor(e/2)+Math.floor(t/3))%2===0;case je.Patterns.PATTERN101:return e*t%2+e*t%3===0;case je.Patterns.PATTERN110:return(e*t%2+e*t%3)%2===0;case je.Patterns.PATTERN111:return(e*t%3+(e+t)%2)%2===0;default:throw new Error("bad maskPattern:"+n)}}je.applyMask=function(e,t){let i=t.size;for(let s=0;s<i;s++)for(let r=0;r<i;r++)t.isReserved(r,s)||t.xor(r,s,m_(e,r,s))};je.getBestMask=function(e,t){let i=Object.keys(je.Patterns).length,s=0,r=1/0;for(let o=0;o<i;o++){t(o),je.applyMask(o,e);let a=je.getPenaltyN1(e)+je.getPenaltyN2(e)+je.getPenaltyN3(e)+je.getPenaltyN4(e);je.applyMask(o,e),a<r&&(r=a,s=o)}return s}});var Ka=oe($a=>{var Wn=Qr(),to=[1,1,1,1,1,1,1,1,1,1,2,2,1,2,2,4,1,2,4,4,2,4,4,4,2,4,6,5,2,4,6,6,2,5,8,8,4,5,8,8,4,5,8,11,4,8,10,11,4,9,12,16,4,9,16,16,6,10,12,18,6,10,17,16,6,11,16,19,6,13,18,21,7,14,21,25,8,16,20,25,8,17,23,25,9,17,23,34,9,18,25,30,10,20,27,32,12,21,29,35,12,23,34,37,12,25,34,40,13,26,35,42,14,28,38,45,15,29,40,48,16,31,43,51,17,33,45,54,18,35,48,57,19,37,51,60,19,38,53,63,20,40,56,66,21,43,59,70,22,45,62,74,24,47,65,77,25,49,68,81],no=[7,10,13,17,10,16,22,28,15,26,36,44,20,36,52,64,26,48,72,88,36,64,96,112,40,72,108,130,48,88,132,156,60,110,160,192,72,130,192,224,80,150,224,264,96,176,260,308,104,198,288,352,120,216,320,384,132,240,360,432,144,280,408,480,168,308,448,532,180,338,504,588,196,364,546,650,224,416,600,700,224,442,644,750,252,476,690,816,270,504,750,900,300,560,810,960,312,588,870,1050,336,644,952,1110,360,700,1020,1200,390,728,1050,1260,420,784,1140,1350,450,812,1200,1440,480,868,1290,1530,510,924,1350,1620,540,980,1440,1710,570,1036,1530,1800,570,1064,1590,1890,600,1120,1680,1980,630,1204,1770,2100,660,1260,1860,2220,720,1316,1950,2310,750,1372,2040,2430];$a.getBlocksCount=function(e,t){switch(t){case Wn.L:return to[(e-1)*4+0];case Wn.M:return to[(e-1)*4+1];case Wn.Q:return to[(e-1)*4+2];case Wn.H:return to[(e-1)*4+3];default:return}};$a.getTotalCodewordsCount=function(e,t){switch(t){case Wn.L:return no[(e-1)*4+0];case Wn.M:return no[(e-1)*4+1];case Wn.Q:return no[(e-1)*4+2];case Wn.H:return no[(e-1)*4+3];default:return}}});var Yu=oe(so=>{var nr=new Uint8Array(512),io=new Uint8Array(256);(function(){let e=1;for(let t=0;t<255;t++)nr[t]=e,io[e]=t,e<<=1,e&256&&(e^=285);for(let t=255;t<512;t++)nr[t]=nr[t-255]})();so.log=function(e){if(e<1)throw new Error("log("+e+")");return io[e]};so.exp=function(e){return nr[e]};so.mul=function(e,t){return e===0||t===0?0:nr[io[e]+io[t]]}});var Zu=oe(ir=>{var ja=Yu();ir.mul=function(e,t){let i=new Uint8Array(e.length+t.length-1);for(let s=0;s<e.length;s++)for(let r=0;r<t.length;r++)i[s+r]^=ja.mul(e[s],t[r]);return i};ir.mod=function(e,t){let i=new Uint8Array(e);for(;i.length-t.length>=0;){let s=i[0];for(let o=0;o<t.length;o++)i[o]^=ja.mul(t[o],s);let r=0;for(;r<i.length&&i[r]===0;)r++;i=i.slice(r)}return i};ir.generateECPolynomial=function(e){let t=new Uint8Array([1]);for(let i=0;i<e;i++)t=ir.mul(t,new Uint8Array([1,ja.exp(i)]));return t}});var Ku=oe((zb,$u)=>{var Ju=Zu();function Qa(n){this.genPoly=void 0,this.degree=n,this.degree&&this.initialize(this.degree)}Qa.prototype.initialize=function(e){this.degree=e,this.genPoly=Ju.generateECPolynomial(this.degree)};Qa.prototype.encode=function(e){if(!this.genPoly)throw new Error("Encoder not initialized");let t=new Uint8Array(e.length+this.degree);t.set(e);let i=Ju.mod(t,this.genPoly),s=this.degree-i.length;if(s>0){let r=new Uint8Array(this.degree);return r.set(i,s),r}return i};$u.exports=Qa});var el=oe(ju=>{ju.isValid=function(e){return!isNaN(e)&&e>=1&&e<=40}});var tl=oe(bn=>{var Qu="[0-9]+",g_="[A-Z $%*+\\-./:]+",sr="(?:[u3000-u303F]|[u3040-u309F]|[u30A0-u30FF]|[uFF00-uFFEF]|[u4E00-u9FAF]|[u2605-u2606]|[u2190-u2195]|u203B|[u2010u2015u2018u2019u2025u2026u201Cu201Du2225u2260]|[u0391-u0451]|[u00A7u00A8u00B1u00B4u00D7u00F7])+";sr=sr.replace(/u/g,"\\u");var __="(?:(?![A-Z0-9 $%*+\\-./:]|"+sr+`)(?:.|[\r
]))+`;bn.KANJI=new RegExp(sr,"g");bn.BYTE_KANJI=new RegExp("[^A-Z0-9 $%*+\\-./:]+","g");bn.BYTE=new RegExp(__,"g");bn.NUMERIC=new RegExp(Qu,"g");bn.ALPHANUMERIC=new RegExp(g_,"g");var y_=new RegExp("^"+sr+"$"),x_=new RegExp("^"+Qu+"$"),v_=new RegExp("^[A-Z0-9 $%*+\\-./:]+$");bn.testKanji=function(e){return y_.test(e)};bn.testNumeric=function(e){return x_.test(e)};bn.testAlphanumeric=function(e){return v_.test(e)}});var qn=oe(lt=>{var M_=el(),nl=tl();lt.NUMERIC={id:"Numeric",bit:1,ccBits:[10,12,14]};lt.ALPHANUMERIC={id:"Alphanumeric",bit:2,ccBits:[9,11,13]};lt.BYTE={id:"Byte",bit:4,ccBits:[8,16,16]};lt.KANJI={id:"Kanji",bit:8,ccBits:[8,10,12]};lt.MIXED={bit:-1};lt.getCharCountIndicator=function(e,t){if(!e.ccBits)throw new Error("Invalid mode: "+e);if(!M_.isValid(t))throw new Error("Invalid version: "+t);return t>=1&&t<10?e.ccBits[0]:t<27?e.ccBits[1]:e.ccBits[2]};lt.getBestModeForData=function(e){return nl.testNumeric(e)?lt.NUMERIC:nl.testAlphanumeric(e)?lt.ALPHANUMERIC:nl.testKanji(e)?lt.KANJI:lt.BYTE};lt.toString=function(e){if(e&&e.id)return e.id;throw new Error("Invalid mode")};lt.isValid=function(e){return e&&e.bit&&e.ccBits};function S_(n){if(typeof n!="string")throw new Error("Param is not a string");switch(n.toLowerCase()){case"numeric":return lt.NUMERIC;case"alphanumeric":return lt.ALPHANUMERIC;case"kanji":return lt.KANJI;case"byte":return lt.BYTE;default:throw new Error("Unknown mode: "+n)}}lt.from=function(e,t){if(lt.isValid(e))return e;try{return S_(e)}catch{return t}}});var rf=oe(Mi=>{var ro=Gn(),w_=Ka(),ef=Qr(),Xn=qn(),il=el(),nf=7973,tf=ro.getBCHDigit(nf);function E_(n,e,t){for(let i=1;i<=40;i++)if(e<=Mi.getCapacity(i,t,n))return i}function sf(n,e){return Xn.getCharCountIndicator(n,e)+4}function b_(n,e){let t=0;return n.forEach(function(i){let s=sf(i.mode,e);t+=s+i.getBitsLength()}),t}function T_(n,e){for(let t=1;t<=40;t++)if(b_(n,t)<=Mi.getCapacity(t,e,Xn.MIXED))return t}Mi.from=function(e,t){return il.isValid(e)?parseInt(e,10):t};Mi.getCapacity=function(e,t,i){if(!il.isValid(e))throw new Error("Invalid QR Code version");typeof i>"u"&&(i=Xn.BYTE);let s=ro.getSymbolTotalCodewords(e),r=w_.getTotalCodewordsCount(e,t),o=(s-r)*8;if(i===Xn.MIXED)return o;let a=o-sf(i,e);switch(i){case Xn.NUMERIC:return Math.floor(a/10*3);case Xn.ALPHANUMERIC:return Math.floor(a/11*2);case Xn.KANJI:return Math.floor(a/13);case Xn.BYTE:default:return Math.floor(a/8)}};Mi.getBestVersionForData=function(e,t){let i,s=ef.from(t,ef.M);if(Array.isArray(e)){if(e.length>1)return T_(e,s);if(e.length===0)return 1;i=e[0]}else i=e;return E_(i.mode,i.getLength(),s)};Mi.getEncodedBits=function(e){if(!il.isValid(e)||e<7)throw new Error("Invalid QR Code version");let t=e<<12;for(;ro.getBCHDigit(t)-tf>=0;)t^=nf<<ro.getBCHDigit(t)-tf;return e<<12|t}});var cf=oe(lf=>{var sl=Gn(),af=1335,A_=21522,of=sl.getBCHDigit(af);lf.getEncodedBits=function(e,t){let i=e.bit<<3|t,s=i<<10;for(;sl.getBCHDigit(s)-of>=0;)s^=af<<sl.getBCHDigit(s)-of;return(i<<10|s)^A_}});var uf=oe((Xb,hf)=>{var C_=qn();function ji(n){this.mode=C_.NUMERIC,this.data=n.toString()}ji.getBitsLength=function(e){return 10*Math.floor(e/3)+(e%3?e%3*3+1:0)};ji.prototype.getLength=function(){return this.data.length};ji.prototype.getBitsLength=function(){return ji.getBitsLength(this.data.length)};ji.prototype.write=function(e){let t,i,s;for(t=0;t+3<=this.data.length;t+=3)i=this.data.substr(t,3),s=parseInt(i,10),e.put(s,10);let r=this.data.length-t;r>0&&(i=this.data.substr(t),s=parseInt(i,10),e.put(s,r*3+1))};hf.exports=ji});var df=oe((Yb,ff)=>{var R_=qn(),rl=["0","1","2","3","4","5","6","7","8","9","A","B","C","D","E","F","G","H","I","J","K","L","M","N","O","P","Q","R","S","T","U","V","W","X","Y","Z"," ","$","%","*","+","-",".","/",":"];function Qi(n){this.mode=R_.ALPHANUMERIC,this.data=n}Qi.getBitsLength=function(e){return 11*Math.floor(e/2)+6*(e%2)};Qi.prototype.getLength=function(){return this.data.length};Qi.prototype.getBitsLength=function(){return Qi.getBitsLength(this.data.length)};Qi.prototype.write=function(e){let t;for(t=0;t+2<=this.data.length;t+=2){let i=rl.indexOf(this.data[t])*45;i+=rl.indexOf(this.data[t+1]),e.put(i,11)}this.data.length%2&&e.put(rl.indexOf(this.data[t]),6)};ff.exports=Qi});var mf=oe((Zb,pf)=>{var P_=qn();function es(n){this.mode=P_.BYTE,typeof n=="string"?this.data=new TextEncoder().encode(n):this.data=new Uint8Array(n)}es.getBitsLength=function(e){return e*8};es.prototype.getLength=function(){return this.data.length};es.prototype.getBitsLength=function(){return es.getBitsLength(this.data.length)};es.prototype.write=function(n){for(let e=0,t=this.data.length;e<t;e++)n.put(this.data[e],8)};pf.exports=es});var _f=oe((Jb,gf)=>{var L_=qn(),I_=Gn();function ts(n){this.mode=L_.KANJI,this.data=n}ts.getBitsLength=function(e){return e*13};ts.prototype.getLength=function(){return this.data.length};ts.prototype.getBitsLength=function(){return ts.getBitsLength(this.data.length)};ts.prototype.write=function(n){let e;for(e=0;e<this.data.length;e++){let t=I_.toSJIS(this.data[e]);if(t>=33088&&t<=40956)t-=33088;else if(t>=57408&&t<=60351)t-=49472;else throw new Error("Invalid SJIS character: "+this.data[e]+`
Make sure your charset is UTF-8`);t=(t>>>8&255)*192+(t&255),n.put(t,13)}};gf.exports=ts});var yf=oe(($b,ol)=>{"use strict";var rr={single_source_shortest_paths:function(n,e,t){var i={},s={};s[e]=0;var r=rr.PriorityQueue.make();r.push(e,0);for(var o,a,l,c,h,u,f,d,g;!r.empty();){o=r.pop(),a=o.value,c=o.cost,h=n[a]||{};for(l in h)h.hasOwnProperty(l)&&(u=h[l],f=c+u,d=s[l],g=typeof s[l]>"u",(g||d>f)&&(s[l]=f,r.push(l,f),i[l]=a))}if(typeof t<"u"&&typeof s[t]>"u"){var _=["Could not find a path from ",e," to ",t,"."].join("");throw new Error(_)}return i},extract_shortest_path_from_predecessor_list:function(n,e){for(var t=[],i=e,s;i;)t.push(i),s=n[i],i=n[i];return t.reverse(),t},find_path:function(n,e,t){var i=rr.single_source_shortest_paths(n,e,t);return rr.extract_shortest_path_from_predecessor_list(i,t)},PriorityQueue:{make:function(n){var e=rr.PriorityQueue,t={},i;n=n||{};for(i in e)e.hasOwnProperty(i)&&(t[i]=e[i]);return t.queue=[],t.sorter=n.sorter||e.default_sorter,t},default_sorter:function(n,e){return n.cost-e.cost},push:function(n,e){var t={value:n,cost:e};this.queue.push(t),this.queue.sort(this.sorter)},pop:function(){return this.queue.shift()},empty:function(){return this.queue.length===0}}};typeof ol<"u"&&(ol.exports=rr)});var Tf=oe(ns=>{var Ge=qn(),Mf=uf(),Sf=df(),wf=mf(),Ef=_f(),or=tl(),oo=Gn(),U_=yf();function xf(n){return unescape(encodeURIComponent(n)).length}function ar(n,e,t){let i=[],s;for(;(s=n.exec(t))!==null;)i.push({data:s[0],index:s.index,mode:e,length:s[0].length});return i}function bf(n){let e=ar(or.NUMERIC,Ge.NUMERIC,n),t=ar(or.ALPHANUMERIC,Ge.ALPHANUMERIC,n),i,s;return oo.isKanjiModeEnabled()?(i=ar(or.BYTE,Ge.BYTE,n),s=ar(or.KANJI,Ge.KANJI,n)):(i=ar(or.BYTE_KANJI,Ge.BYTE,n),s=[]),e.concat(t,i,s).sort(function(o,a){return o.index-a.index}).map(function(o){return{data:o.data,mode:o.mode,length:o.length}})}function al(n,e){switch(e){case Ge.NUMERIC:return Mf.getBitsLength(n);case Ge.ALPHANUMERIC:return Sf.getBitsLength(n);case Ge.KANJI:return Ef.getBitsLength(n);case Ge.BYTE:return wf.getBitsLength(n)}}function N_(n){return n.reduce(function(e,t){let i=e.length-1>=0?e[e.length-1]:null;return i&&i.mode===t.mode?(e[e.length-1].data+=t.data,e):(e.push(t),e)},[])}function D_(n){let e=[];for(let t=0;t<n.length;t++){let i=n[t];switch(i.mode){case Ge.NUMERIC:e.push([i,{data:i.data,mode:Ge.ALPHANUMERIC,length:i.length},{data:i.data,mode:Ge.BYTE,length:i.length}]);break;case Ge.ALPHANUMERIC:e.push([i,{data:i.data,mode:Ge.BYTE,length:i.length}]);break;case Ge.KANJI:e.push([i,{data:i.data,mode:Ge.BYTE,length:xf(i.data)}]);break;case Ge.BYTE:e.push([{data:i.data,mode:Ge.BYTE,length:xf(i.data)}])}}return e}function O_(n,e){let t={},i={start:{}},s=["start"];for(let r=0;r<n.length;r++){let o=n[r],a=[];for(let l=0;l<o.length;l++){let c=o[l],h=""+r+l;a.push(h),t[h]={node:c,lastCount:0},i[h]={};for(let u=0;u<s.length;u++){let f=s[u];t[f]&&t[f].node.mode===c.mode?(i[f][h]=al(t[f].lastCount+c.length,c.mode)-al(t[f].lastCount,c.mode),t[f].lastCount+=c.length):(t[f]&&(t[f].lastCount=c.length),i[f][h]=al(c.length,c.mode)+4+Ge.getCharCountIndicator(c.mode,e))}}s=a}for(let r=0;r<s.length;r++)i[s[r]].end=0;return{map:i,table:t}}function vf(n,e){let t,i=Ge.getBestModeForData(n);if(t=Ge.from(e,i),t!==Ge.BYTE&&t.bit<i.bit)throw new Error('"'+n+'" cannot be encoded with mode '+Ge.toString(t)+`.
 Suggested mode is: `+Ge.toString(i));switch(t===Ge.KANJI&&!oo.isKanjiModeEnabled()&&(t=Ge.BYTE),t){case Ge.NUMERIC:return new Mf(n);case Ge.ALPHANUMERIC:return new Sf(n);case Ge.KANJI:return new Ef(n);case Ge.BYTE:return new wf(n)}}ns.fromArray=function(e){return e.reduce(function(t,i){return typeof i=="string"?t.push(vf(i,null)):i.data&&t.push(vf(i.data,i.mode)),t},[])};ns.fromString=function(e,t){let i=bf(e,oo.isKanjiModeEnabled()),s=D_(i),r=O_(s,t),o=U_.find_path(r.map,"start","end"),a=[];for(let l=1;l<o.length-1;l++)a.push(r.table[o[l]].node);return ns.fromArray(N_(a))};ns.rawSplit=function(e){return ns.fromArray(bf(e,oo.isKanjiModeEnabled()))}});var dl=oe(Af=>{var lo=Gn(),ll=Qr(),B_=ku(),F_=Vu(),k_=Hu(),z_=qu(),ul=Xu(),fl=Ka(),V_=Ku(),ao=rf(),H_=cf(),G_=qn(),cl=Tf();function W_(n,e){let t=n.size,i=z_.getPositions(e);for(let s=0;s<i.length;s++){let r=i[s][0],o=i[s][1];for(let a=-1;a<=7;a++)if(!(r+a<=-1||t<=r+a))for(let l=-1;l<=7;l++)o+l<=-1||t<=o+l||(a>=0&&a<=6&&(l===0||l===6)||l>=0&&l<=6&&(a===0||a===6)||a>=2&&a<=4&&l>=2&&l<=4?n.set(r+a,o+l,!0,!0):n.set(r+a,o+l,!1,!0))}}function q_(n){let e=n.size;for(let t=8;t<e-8;t++){let i=t%2===0;n.set(t,6,i,!0),n.set(6,t,i,!0)}}function X_(n,e){let t=k_.getPositions(e);for(let i=0;i<t.length;i++){let s=t[i][0],r=t[i][1];for(let o=-2;o<=2;o++)for(let a=-2;a<=2;a++)o===-2||o===2||a===-2||a===2||o===0&&a===0?n.set(s+o,r+a,!0,!0):n.set(s+o,r+a,!1,!0)}}function Y_(n,e){let t=n.size,i=ao.getEncodedBits(e),s,r,o;for(let a=0;a<18;a++)s=Math.floor(a/3),r=a%3+t-8-3,o=(i>>a&1)===1,n.set(s,r,o,!0),n.set(r,s,o,!0)}function hl(n,e,t){let i=n.size,s=H_.getEncodedBits(e,t),r,o;for(r=0;r<15;r++)o=(s>>r&1)===1,r<6?n.set(r,8,o,!0):r<8?n.set(r+1,8,o,!0):n.set(i-15+r,8,o,!0),r<8?n.set(8,i-r-1,o,!0):r<9?n.set(8,15-r-1+1,o,!0):n.set(8,15-r-1,o,!0);n.set(i-8,8,1,!0)}function Z_(n,e){let t=n.size,i=-1,s=t-1,r=7,o=0;for(let a=t-1;a>0;a-=2)for(a===6&&a--;;){for(let l=0;l<2;l++)if(!n.isReserved(s,a-l)){let c=!1;o<e.length&&(c=(e[o]>>>r&1)===1),n.set(s,a-l,c),r--,r===-1&&(o++,r=7)}if(s+=i,s<0||t<=s){s-=i,i=-i;break}}}function J_(n,e,t){let i=new B_;t.forEach(function(l){i.put(l.mode.bit,4),i.put(l.getLength(),G_.getCharCountIndicator(l.mode,n)),l.write(i)});let s=lo.getSymbolTotalCodewords(n),r=fl.getTotalCodewordsCount(n,e),o=(s-r)*8;for(i.getLengthInBits()+4<=o&&i.put(0,4);i.getLengthInBits()%8!==0;)i.putBit(0);let a=(o-i.getLengthInBits())/8;for(let l=0;l<a;l++)i.put(l%2?17:236,8);return $_(i,n,e)}function $_(n,e,t){let i=lo.getSymbolTotalCodewords(e),s=fl.getTotalCodewordsCount(e,t),r=i-s,o=fl.getBlocksCount(e,t),a=i%o,l=o-a,c=Math.floor(i/o),h=Math.floor(r/o),u=h+1,f=c-h,d=new V_(f),g=0,_=new Array(o),m=new Array(o),p=0,E=new Uint8Array(n.buffer);for(let T=0;T<o;T++){let W=T<l?h:u;_[T]=E.slice(g,g+W),m[T]=d.encode(_[T]),g+=W,p=Math.max(p,W)}let x=new Uint8Array(i),b=0,P,A;for(P=0;P<p;P++)for(A=0;A<o;A++)P<_[A].length&&(x[b++]=_[A][P]);for(P=0;P<f;P++)for(A=0;A<o;A++)x[b++]=m[A][P];return x}function K_(n,e,t,i){let s;if(Array.isArray(n))s=cl.fromArray(n);else if(typeof n=="string"){let c=e;if(!c){let h=cl.rawSplit(n);c=ao.getBestVersionForData(h,t)}s=cl.fromString(n,c||40)}else throw new Error("Invalid data");let r=ao.getBestVersionForData(s,t);if(!r)throw new Error("The amount of data is too big to be stored in a QR Code");if(!e)e=r;else if(e<r)throw new Error(`
The chosen QR Code version cannot contain this amount of data.
Minimum version required to store current data is: `+r+`.
`);let o=J_(e,t,s),a=lo.getSymbolSize(e),l=new F_(a);return W_(l,e),q_(l),X_(l,e),hl(l,t,0),e>=7&&Y_(l,e),Z_(l,o),isNaN(i)&&(i=ul.getBestMask(l,hl.bind(null,l,t))),ul.applyMask(i,l),hl(l,t,i),{modules:l,version:e,errorCorrectionLevel:t,maskPattern:i,segments:s}}Af.create=function(e,t){if(typeof e>"u"||e==="")throw new Error("No input text");let i=ll.M,s,r;return typeof t<"u"&&(i=ll.from(t.errorCorrectionLevel,ll.M),s=ao.from(t.version),r=ul.from(t.maskPattern),t.toSJISFunc&&lo.setToSJISFunction(t.toSJISFunc)),K_(e,s,i,r)}});var pl=oe((Qb,Rf)=>{"use strict";var j_=require("util"),Cf=require("stream"),en=Rf.exports=function(){Cf.call(this),this._buffers=[],this._buffered=0,this._reads=[],this._paused=!1,this._encoding="utf8",this.writable=!0};j_.inherits(en,Cf);en.prototype.read=function(n,e){this._reads.push({length:Math.abs(n),allowLess:n<0,func:e}),process.nextTick(function(){this._process(),this._paused&&this._reads&&this._reads.length>0&&(this._paused=!1,this.emit("drain"))}.bind(this))};en.prototype.write=function(n,e){if(!this.writable)return this.emit("error",new Error("Stream not writable")),!1;let t;return Buffer.isBuffer(n)?t=n:t=Buffer.from(n,e||this._encoding),this._buffers.push(t),this._buffered+=t.length,this._process(),this._reads&&this._reads.length===0&&(this._paused=!0),this.writable&&!this._paused};en.prototype.end=function(n,e){n&&this.write(n,e),this.writable=!1,this._buffers&&(this._buffers.length===0?this._end():(this._buffers.push(null),this._process()))};en.prototype.destroySoon=en.prototype.end;en.prototype._end=function(){this._reads.length>0&&this.emit("error",new Error("Unexpected end of input")),this.destroy()};en.prototype.destroy=function(){this._buffers&&(this.writable=!1,this._reads=null,this._buffers=null,this.emit("close"))};en.prototype._processReadAllowingLess=function(n){this._reads.shift();let e=this._buffers[0];e.length>n.length?(this._buffered-=n.length,this._buffers[0]=e.slice(n.length),n.func.call(this,e.slice(0,n.length))):(this._buffered-=e.length,this._buffers.shift(),n.func.call(this,e))};en.prototype._processRead=function(n){this._reads.shift();let e=0,t=0,i=Buffer.alloc(n.length);for(;e<n.length;){let s=this._buffers[t++],r=Math.min(s.length,n.length-e);s.copy(i,e,0,r),e+=r,r!==s.length&&(this._buffers[--t]=s.slice(r))}t>0&&this._buffers.splice(0,t),this._buffered-=n.length,n.func.call(this,i)};en.prototype._process=function(){try{for(;this._buffered>0&&this._reads&&this._reads.length>0;){let n=this._reads[0];if(n.allowLess)this._processReadAllowingLess(n);else if(this._buffered>=n.length)this._processRead(n);else break}this._buffers&&!this.writable&&this._end()}catch(n){this.emit("error",n)}}});var gl=oe(ml=>{"use strict";var Yn=[{x:[0],y:[0]},{x:[4],y:[0]},{x:[0,4],y:[4]},{x:[2,6],y:[0,4]},{x:[0,2,4,6],y:[2,6]},{x:[1,3,5,7],y:[0,2,4,6]},{x:[0,1,2,3,4,5,6,7],y:[1,3,5,7]}];ml.getImagePasses=function(n,e){let t=[],i=n%8,s=e%8,r=(n-i)/8,o=(e-s)/8;for(let a=0;a<Yn.length;a++){let l=Yn[a],c=r*l.x.length,h=o*l.y.length;for(let u=0;u<l.x.length&&l.x[u]<i;u++)c++;for(let u=0;u<l.y.length&&l.y[u]<s;u++)h++;c>0&&h>0&&t.push({width:c,height:h,index:a})}return t};ml.getInterlaceIterator=function(n){return function(e,t,i){let s=e%Yn[i].x.length,r=(e-s)/Yn[i].x.length*8+Yn[i].x[s],o=t%Yn[i].y.length,a=(t-o)/Yn[i].y.length*8+Yn[i].y[o];return r*4+a*n*4}}});var _l=oe((tT,Pf)=>{"use strict";Pf.exports=function(e,t,i){let s=e+t-i,r=Math.abs(s-e),o=Math.abs(s-t),a=Math.abs(s-i);return r<=o&&r<=a?e:o<=a?t:i}});var yl=oe((nT,If)=>{"use strict";var Q_=gl(),ey=_l();function Lf(n,e,t){let i=n*e;return t!==8&&(i=Math.ceil(i/(8/t))),i}var is=If.exports=function(n,e){let t=n.width,i=n.height,s=n.interlace,r=n.bpp,o=n.depth;if(this.read=e.read,this.write=e.write,this.complete=e.complete,this._imageIndex=0,this._images=[],s){let a=Q_.getImagePasses(t,i);for(let l=0;l<a.length;l++)this._images.push({byteWidth:Lf(a[l].width,r,o),height:a[l].height,lineIndex:0})}else this._images.push({byteWidth:Lf(t,r,o),height:i,lineIndex:0});o===8?this._xComparison=r:o===16?this._xComparison=r*2:this._xComparison=1};is.prototype.start=function(){this.read(this._images[this._imageIndex].byteWidth+1,this._reverseFilterLine.bind(this))};is.prototype._unFilterType1=function(n,e,t){let i=this._xComparison,s=i-1;for(let r=0;r<t;r++){let o=n[1+r],a=r>s?e[r-i]:0;e[r]=o+a}};is.prototype._unFilterType2=function(n,e,t){let i=this._lastLine;for(let s=0;s<t;s++){let r=n[1+s],o=i?i[s]:0;e[s]=r+o}};is.prototype._unFilterType3=function(n,e,t){let i=this._xComparison,s=i-1,r=this._lastLine;for(let o=0;o<t;o++){let a=n[1+o],l=r?r[o]:0,c=o>s?e[o-i]:0,h=Math.floor((c+l)/2);e[o]=a+h}};is.prototype._unFilterType4=function(n,e,t){let i=this._xComparison,s=i-1,r=this._lastLine;for(let o=0;o<t;o++){let a=n[1+o],l=r?r[o]:0,c=o>s?e[o-i]:0,h=o>s&&r?r[o-i]:0,u=ey(c,l,h);e[o]=a+u}};is.prototype._reverseFilterLine=function(n){let e=n[0],t,i=this._images[this._imageIndex],s=i.byteWidth;if(e===0)t=n.slice(1,s+1);else switch(t=Buffer.alloc(s),e){case 1:this._unFilterType1(n,t,s);break;case 2:this._unFilterType2(n,t,s);break;case 3:this._unFilterType3(n,t,s);break;case 4:this._unFilterType4(n,t,s);break;default:throw new Error("Unrecognised filter type - "+e)}this.write(t),i.lineIndex++,i.lineIndex>=i.height?(this._lastLine=null,this._imageIndex++,i=this._images[this._imageIndex]):this._lastLine=t,i?this.read(i.byteWidth+1,this._reverseFilterLine.bind(this)):(this._lastLine=null,this.complete())}});var Df=oe((iT,Nf)=>{"use strict";var ty=require("util"),Uf=pl(),ny=yl(),iy=Nf.exports=function(n){Uf.call(this);let e=[],t=this;this._filter=new ny(n,{read:this.read.bind(this),write:function(i){e.push(i)},complete:function(){t.emit("complete",Buffer.concat(e))}}),this._filter.start()};ty.inherits(iy,Uf)});var ss=oe((sT,Of)=>{"use strict";Of.exports={PNG_SIGNATURE:[137,80,78,71,13,10,26,10],TYPE_IHDR:1229472850,TYPE_IEND:1229278788,TYPE_IDAT:1229209940,TYPE_PLTE:1347179589,TYPE_tRNS:1951551059,TYPE_gAMA:1732332865,COLORTYPE_GRAYSCALE:0,COLORTYPE_PALETTE:1,COLORTYPE_COLOR:2,COLORTYPE_ALPHA:4,COLORTYPE_PALETTE_COLOR:3,COLORTYPE_COLOR_ALPHA:6,COLORTYPE_TO_BPP_MAP:{0:1,2:3,3:1,4:2,6:4},GAMMA_DIVISION:1e5}});var Ml=oe((rT,Bf)=>{"use strict";var xl=[];(function(){for(let n=0;n<256;n++){let e=n;for(let t=0;t<8;t++)e&1?e=3988292384^e>>>1:e=e>>>1;xl[n]=e}})();var vl=Bf.exports=function(){this._crc=-1};vl.prototype.write=function(n){for(let e=0;e<n.length;e++)this._crc=xl[(this._crc^n[e])&255]^this._crc>>>8;return!0};vl.prototype.crc32=function(){return this._crc^-1};vl.crc32=function(n){let e=-1;for(let t=0;t<n.length;t++)e=xl[(e^n[t])&255]^e>>>8;return e^-1}});var Sl=oe((oT,Ff)=>{"use strict";var ht=ss(),sy=Ml(),gt=Ff.exports=function(n,e){this._options=n,n.checkCRC=n.checkCRC!==!1,this._hasIHDR=!1,this._hasIEND=!1,this._emittedHeadersFinished=!1,this._palette=[],this._colorType=0,this._chunks={},this._chunks[ht.TYPE_IHDR]=this._handleIHDR.bind(this),this._chunks[ht.TYPE_IEND]=this._handleIEND.bind(this),this._chunks[ht.TYPE_IDAT]=this._handleIDAT.bind(this),this._chunks[ht.TYPE_PLTE]=this._handlePLTE.bind(this),this._chunks[ht.TYPE_tRNS]=this._handleTRNS.bind(this),this._chunks[ht.TYPE_gAMA]=this._handleGAMA.bind(this),this.read=e.read,this.error=e.error,this.metadata=e.metadata,this.gamma=e.gamma,this.transColor=e.transColor,this.palette=e.palette,this.parsed=e.parsed,this.inflateData=e.inflateData,this.finished=e.finished,this.simpleTransparency=e.simpleTransparency,this.headersFinished=e.headersFinished||function(){}};gt.prototype.start=function(){this.read(ht.PNG_SIGNATURE.length,this._parseSignature.bind(this))};gt.prototype._parseSignature=function(n){let e=ht.PNG_SIGNATURE;for(let t=0;t<e.length;t++)if(n[t]!==e[t]){this.error(new Error("Invalid file signature"));return}this.read(8,this._parseChunkBegin.bind(this))};gt.prototype._parseChunkBegin=function(n){let e=n.readUInt32BE(0),t=n.readUInt32BE(4),i="";for(let r=4;r<8;r++)i+=String.fromCharCode(n[r]);let s=!!(n[4]&32);if(!this._hasIHDR&&t!==ht.TYPE_IHDR){this.error(new Error("Expected IHDR on beggining"));return}if(this._crc=new sy,this._crc.write(Buffer.from(i)),this._chunks[t])return this._chunks[t](e);if(!s){this.error(new Error("Unsupported critical chunk type "+i));return}this.read(e+4,this._skipChunk.bind(this))};gt.prototype._skipChunk=function(){this.read(8,this._parseChunkBegin.bind(this))};gt.prototype._handleChunkEnd=function(){this.read(4,this._parseChunkEnd.bind(this))};gt.prototype._parseChunkEnd=function(n){let e=n.readInt32BE(0),t=this._crc.crc32();if(this._options.checkCRC&&t!==e){this.error(new Error("Crc error - "+e+" - "+t));return}this._hasIEND||this.read(8,this._parseChunkBegin.bind(this))};gt.prototype._handleIHDR=function(n){this.read(n,this._parseIHDR.bind(this))};gt.prototype._parseIHDR=function(n){this._crc.write(n);let e=n.readUInt32BE(0),t=n.readUInt32BE(4),i=n[8],s=n[9],r=n[10],o=n[11],a=n[12];if(i!==8&&i!==4&&i!==2&&i!==1&&i!==16){this.error(new Error("Unsupported bit depth "+i));return}if(!(s in ht.COLORTYPE_TO_BPP_MAP)){this.error(new Error("Unsupported color type"));return}if(r!==0){this.error(new Error("Unsupported compression method"));return}if(o!==0){this.error(new Error("Unsupported filter method"));return}if(a!==0&&a!==1){this.error(new Error("Unsupported interlace method"));return}this._colorType=s;let l=ht.COLORTYPE_TO_BPP_MAP[this._colorType];this._hasIHDR=!0,this.metadata({width:e,height:t,depth:i,interlace:!!a,palette:!!(s&ht.COLORTYPE_PALETTE),color:!!(s&ht.COLORTYPE_COLOR),alpha:!!(s&ht.COLORTYPE_ALPHA),bpp:l,colorType:s}),this._handleChunkEnd()};gt.prototype._handlePLTE=function(n){this.read(n,this._parsePLTE.bind(this))};gt.prototype._parsePLTE=function(n){this._crc.write(n);let e=Math.floor(n.length/3);for(let t=0;t<e;t++)this._palette.push([n[t*3],n[t*3+1],n[t*3+2],255]);this.palette(this._palette),this._handleChunkEnd()};gt.prototype._handleTRNS=function(n){this.simpleTransparency(),this.read(n,this._parseTRNS.bind(this))};gt.prototype._parseTRNS=function(n){if(this._crc.write(n),this._colorType===ht.COLORTYPE_PALETTE_COLOR){if(this._palette.length===0){this.error(new Error("Transparency chunk must be after palette"));return}if(n.length>this._palette.length){this.error(new Error("More transparent colors than palette size"));return}for(let e=0;e<n.length;e++)this._palette[e][3]=n[e];this.palette(this._palette)}this._colorType===ht.COLORTYPE_GRAYSCALE&&this.transColor([n.readUInt16BE(0)]),this._colorType===ht.COLORTYPE_COLOR&&this.transColor([n.readUInt16BE(0),n.readUInt16BE(2),n.readUInt16BE(4)]),this._handleChunkEnd()};gt.prototype._handleGAMA=function(n){this.read(n,this._parseGAMA.bind(this))};gt.prototype._parseGAMA=function(n){this._crc.write(n),this.gamma(n.readUInt32BE(0)/ht.GAMMA_DIVISION),this._handleChunkEnd()};gt.prototype._handleIDAT=function(n){this._emittedHeadersFinished||(this._emittedHeadersFinished=!0,this.headersFinished()),this.read(-n,this._parseIDAT.bind(this,n))};gt.prototype._parseIDAT=function(n,e){if(this._crc.write(e),this._colorType===ht.COLORTYPE_PALETTE_COLOR&&this._palette.length===0)throw new Error("Expected palette not found");this.inflateData(e);let t=n-e.length;t>0?this._handleIDAT(t):this._handleChunkEnd()};gt.prototype._handleIEND=function(n){this.read(n,this._parseIEND.bind(this))};gt.prototype._parseIEND=function(n){this._crc.write(n),this._hasIEND=!0,this._handleChunkEnd(),this.finished&&this.finished()}});var wl=oe(zf=>{"use strict";var kf=gl(),ry=[function(){},function(n,e,t,i){if(i===e.length)throw new Error("Ran out of data");let s=e[i];n[t]=s,n[t+1]=s,n[t+2]=s,n[t+3]=255},function(n,e,t,i){if(i+1>=e.length)throw new Error("Ran out of data");let s=e[i];n[t]=s,n[t+1]=s,n[t+2]=s,n[t+3]=e[i+1]},function(n,e,t,i){if(i+2>=e.length)throw new Error("Ran out of data");n[t]=e[i],n[t+1]=e[i+1],n[t+2]=e[i+2],n[t+3]=255},function(n,e,t,i){if(i+3>=e.length)throw new Error("Ran out of data");n[t]=e[i],n[t+1]=e[i+1],n[t+2]=e[i+2],n[t+3]=e[i+3]}],oy=[function(){},function(n,e,t,i){let s=e[0];n[t]=s,n[t+1]=s,n[t+2]=s,n[t+3]=i},function(n,e,t){let i=e[0];n[t]=i,n[t+1]=i,n[t+2]=i,n[t+3]=e[1]},function(n,e,t,i){n[t]=e[0],n[t+1]=e[1],n[t+2]=e[2],n[t+3]=i},function(n,e,t){n[t]=e[0],n[t+1]=e[1],n[t+2]=e[2],n[t+3]=e[3]}];function ay(n,e){let t=[],i=0;function s(){if(i===n.length)throw new Error("Ran out of data");let r=n[i];i++;let o,a,l,c,h,u,f,d;switch(e){default:throw new Error("unrecognised depth");case 16:f=n[i],i++,t.push((r<<8)+f);break;case 4:f=r&15,d=r>>4,t.push(d,f);break;case 2:h=r&3,u=r>>2&3,f=r>>4&3,d=r>>6&3,t.push(d,f,u,h);break;case 1:o=r&1,a=r>>1&1,l=r>>2&1,c=r>>3&1,h=r>>4&1,u=r>>5&1,f=r>>6&1,d=r>>7&1,t.push(d,f,u,h,c,l,a,o);break}}return{get:function(r){for(;t.length<r;)s();let o=t.slice(0,r);return t=t.slice(r),o},resetAfterLine:function(){t.length=0},end:function(){if(i!==n.length)throw new Error("extra data found")}}}function ly(n,e,t,i,s,r){let o=n.width,a=n.height,l=n.index;for(let c=0;c<a;c++)for(let h=0;h<o;h++){let u=t(h,c,l);ry[i](e,s,u,r),r+=i}return r}function cy(n,e,t,i,s,r){let o=n.width,a=n.height,l=n.index;for(let c=0;c<a;c++){for(let h=0;h<o;h++){let u=s.get(i),f=t(h,c,l);oy[i](e,u,f,r)}s.resetAfterLine()}}zf.dataToBitMap=function(n,e){let t=e.width,i=e.height,s=e.depth,r=e.bpp,o=e.interlace,a;s!==8&&(a=ay(n,s));let l;s<=8?l=Buffer.alloc(t*i*4):l=new Uint16Array(t*i*4);let c=Math.pow(2,s)-1,h=0,u,f;if(o)u=kf.getImagePasses(t,i),f=kf.getInterlaceIterator(t,i);else{let d=0;f=function(){let g=d;return d+=4,g},u=[{width:t,height:i}]}for(let d=0;d<u.length;d++)s===8?h=ly(u[d],l,f,r,n,h):cy(u[d],l,f,r,a,c);if(s===8){if(h!==n.length)throw new Error("extra data found")}else a.end();return l}});var El=oe((lT,Vf)=>{"use strict";function hy(n,e,t,i,s){let r=0;for(let o=0;o<i;o++)for(let a=0;a<t;a++){let l=s[n[r]];if(!l)throw new Error("index "+n[r]+" not in palette");for(let c=0;c<4;c++)e[r+c]=l[c];r+=4}}function uy(n,e,t,i,s){let r=0;for(let o=0;o<i;o++)for(let a=0;a<t;a++){let l=!1;if(s.length===1?s[0]===n[r]&&(l=!0):s[0]===n[r]&&s[1]===n[r+1]&&s[2]===n[r+2]&&(l=!0),l)for(let c=0;c<4;c++)e[r+c]=0;r+=4}}function fy(n,e,t,i,s){let r=255,o=Math.pow(2,s)-1,a=0;for(let l=0;l<i;l++)for(let c=0;c<t;c++){for(let h=0;h<4;h++)e[a+h]=Math.floor(n[a+h]*r/o+.5);a+=4}}Vf.exports=function(n,e){let t=e.depth,i=e.width,s=e.height,r=e.colorType,o=e.transColor,a=e.palette,l=n;return r===3?hy(n,l,i,s,a):(o&&uy(n,l,i,s,o),t!==8&&(t===16&&(l=Buffer.alloc(i*s*4)),fy(n,l,i,s,t))),l}});var Wf=oe((cT,Gf)=>{"use strict";var dy=require("util"),bl=require("zlib"),Hf=pl(),py=Df(),my=Sl(),gy=wl(),_y=El(),fn=Gf.exports=function(n){Hf.call(this),this._parser=new my(n,{read:this.read.bind(this),error:this._handleError.bind(this),metadata:this._handleMetaData.bind(this),gamma:this.emit.bind(this,"gamma"),palette:this._handlePalette.bind(this),transColor:this._handleTransColor.bind(this),finished:this._finished.bind(this),inflateData:this._inflateData.bind(this),simpleTransparency:this._simpleTransparency.bind(this),headersFinished:this._headersFinished.bind(this)}),this._options=n,this.writable=!0,this._parser.start()};dy.inherits(fn,Hf);fn.prototype._handleError=function(n){this.emit("error",n),this.writable=!1,this.destroy(),this._inflate&&this._inflate.destroy&&this._inflate.destroy(),this._filter&&(this._filter.destroy(),this._filter.on("error",function(){})),this.errord=!0};fn.prototype._inflateData=function(n){if(!this._inflate)if(this._bitmapInfo.interlace)this._inflate=bl.createInflate(),this._inflate.on("error",this.emit.bind(this,"error")),this._filter.on("complete",this._complete.bind(this)),this._inflate.pipe(this._filter);else{let t=((this._bitmapInfo.width*this._bitmapInfo.bpp*this._bitmapInfo.depth+7>>3)+1)*this._bitmapInfo.height,i=Math.max(t,bl.Z_MIN_CHUNK);this._inflate=bl.createInflate({chunkSize:i});let s=t,r=this.emit.bind(this,"error");this._inflate.on("error",function(a){s&&r(a)}),this._filter.on("complete",this._complete.bind(this));let o=this._filter.write.bind(this._filter);this._inflate.on("data",function(a){s&&(a.length>s&&(a=a.slice(0,s)),s-=a.length,o(a))}),this._inflate.on("end",this._filter.end.bind(this._filter))}this._inflate.write(n)};fn.prototype._handleMetaData=function(n){this._metaData=n,this._bitmapInfo=Object.create(n),this._filter=new py(this._bitmapInfo)};fn.prototype._handleTransColor=function(n){this._bitmapInfo.transColor=n};fn.prototype._handlePalette=function(n){this._bitmapInfo.palette=n};fn.prototype._simpleTransparency=function(){this._metaData.alpha=!0};fn.prototype._headersFinished=function(){this.emit("metadata",this._metaData)};fn.prototype._finished=function(){this.errord||(this._inflate?this._inflate.end():this.emit("error","No Inflate block"))};fn.prototype._complete=function(n){if(this.errord)return;let e;try{let t=gy.dataToBitMap(n,this._bitmapInfo);e=_y(t,this._bitmapInfo),t=null}catch(t){this._handleError(t);return}this.emit("parsed",e)}});var Xf=oe((hT,qf)=>{"use strict";var Zt=ss();qf.exports=function(n,e,t,i){let s=[Zt.COLORTYPE_COLOR_ALPHA,Zt.COLORTYPE_ALPHA].indexOf(i.colorType)!==-1;if(i.colorType===i.inputColorType){let g=function(){let _=new ArrayBuffer(2);return new DataView(_).setInt16(0,256,!0),new Int16Array(_)[0]!==256}();if(i.bitDepth===8||i.bitDepth===16&&g)return n}let r=i.bitDepth!==16?n:new Uint16Array(n.buffer),o=255,a=Zt.COLORTYPE_TO_BPP_MAP[i.inputColorType];a===4&&!i.inputHasAlpha&&(a=3);let l=Zt.COLORTYPE_TO_BPP_MAP[i.colorType];i.bitDepth===16&&(o=65535,l*=2);let c=Buffer.alloc(e*t*l),h=0,u=0,f=i.bgColor||{};f.red===void 0&&(f.red=o),f.green===void 0&&(f.green=o),f.blue===void 0&&(f.blue=o);function d(){let g,_,m,p=o;switch(i.inputColorType){case Zt.COLORTYPE_COLOR_ALPHA:p=r[h+3],g=r[h],_=r[h+1],m=r[h+2];break;case Zt.COLORTYPE_COLOR:g=r[h],_=r[h+1],m=r[h+2];break;case Zt.COLORTYPE_ALPHA:p=r[h+1],g=r[h],_=g,m=g;break;case Zt.COLORTYPE_GRAYSCALE:g=r[h],_=g,m=g;break;default:throw new Error("input color type:"+i.inputColorType+" is not supported at present")}return i.inputHasAlpha&&(s||(p/=o,g=Math.min(Math.max(Math.round((1-p)*f.red+p*g),0),o),_=Math.min(Math.max(Math.round((1-p)*f.green+p*_),0),o),m=Math.min(Math.max(Math.round((1-p)*f.blue+p*m),0),o))),{red:g,green:_,blue:m,alpha:p}}for(let g=0;g<t;g++)for(let _=0;_<e;_++){let m=d(r,h);switch(i.colorType){case Zt.COLORTYPE_COLOR_ALPHA:case Zt.COLORTYPE_COLOR:i.bitDepth===8?(c[u]=m.red,c[u+1]=m.green,c[u+2]=m.blue,s&&(c[u+3]=m.alpha)):(c.writeUInt16BE(m.red,u),c.writeUInt16BE(m.green,u+2),c.writeUInt16BE(m.blue,u+4),s&&c.writeUInt16BE(m.alpha,u+6));break;case Zt.COLORTYPE_ALPHA:case Zt.COLORTYPE_GRAYSCALE:{let p=(m.red+m.green+m.blue)/3;i.bitDepth===8?(c[u]=p,s&&(c[u+1]=m.alpha)):(c.writeUInt16BE(p,u),s&&c.writeUInt16BE(m.alpha,u+2));break}default:throw new Error("unrecognised color Type "+i.colorType)}h+=a,u+=l}return c}});var Jf=oe((uT,Zf)=>{"use strict";var Yf=_l();function yy(n,e,t,i,s){for(let r=0;r<t;r++)i[s+r]=n[e+r]}function xy(n,e,t){let i=0,s=e+t;for(let r=e;r<s;r++)i+=Math.abs(n[r]);return i}function vy(n,e,t,i,s,r){for(let o=0;o<t;o++){let a=o>=r?n[e+o-r]:0,l=n[e+o]-a;i[s+o]=l}}function My(n,e,t,i){let s=0;for(let r=0;r<t;r++){let o=r>=i?n[e+r-i]:0,a=n[e+r]-o;s+=Math.abs(a)}return s}function Sy(n,e,t,i,s){for(let r=0;r<t;r++){let o=e>0?n[e+r-t]:0,a=n[e+r]-o;i[s+r]=a}}function wy(n,e,t){let i=0,s=e+t;for(let r=e;r<s;r++){let o=e>0?n[r-t]:0,a=n[r]-o;i+=Math.abs(a)}return i}function Ey(n,e,t,i,s,r){for(let o=0;o<t;o++){let a=o>=r?n[e+o-r]:0,l=e>0?n[e+o-t]:0,c=n[e+o]-(a+l>>1);i[s+o]=c}}function by(n,e,t,i){let s=0;for(let r=0;r<t;r++){let o=r>=i?n[e+r-i]:0,a=e>0?n[e+r-t]:0,l=n[e+r]-(o+a>>1);s+=Math.abs(l)}return s}function Ty(n,e,t,i,s,r){for(let o=0;o<t;o++){let a=o>=r?n[e+o-r]:0,l=e>0?n[e+o-t]:0,c=e>0&&o>=r?n[e+o-(t+r)]:0,h=n[e+o]-Yf(a,l,c);i[s+o]=h}}function Ay(n,e,t,i){let s=0;for(let r=0;r<t;r++){let o=r>=i?n[e+r-i]:0,a=e>0?n[e+r-t]:0,l=e>0&&r>=i?n[e+r-(t+i)]:0,c=n[e+r]-Yf(o,a,l);s+=Math.abs(c)}return s}var Cy={0:yy,1:vy,2:Sy,3:Ey,4:Ty},Ry={0:xy,1:My,2:wy,3:by,4:Ay};Zf.exports=function(n,e,t,i,s){let r;if(!("filterType"in i)||i.filterType===-1)r=[0,1,2,3,4];else if(typeof i.filterType=="number")r=[i.filterType];else throw new Error("unrecognised filter types");i.bitDepth===16&&(s*=2);let o=e*s,a=0,l=0,c=Buffer.alloc((o+1)*t),h=r[0];for(let u=0;u<t;u++){if(r.length>1){let f=1/0;for(let d=0;d<r.length;d++){let g=Ry[r[d]](n,l,o,s);g<f&&(h=r[d],f=g)}}c[a]=h,a++,Cy[h](n,l,o,c,a,s),a+=o,l+=o}return c}});var Tl=oe((fT,$f)=>{"use strict";var Mt=ss(),Py=Ml(),Ly=Xf(),Iy=Jf(),Uy=require("zlib"),Zn=$f.exports=function(n){if(this._options=n,n.deflateChunkSize=n.deflateChunkSize||32*1024,n.deflateLevel=n.deflateLevel!=null?n.deflateLevel:9,n.deflateStrategy=n.deflateStrategy!=null?n.deflateStrategy:3,n.inputHasAlpha=n.inputHasAlpha!=null?n.inputHasAlpha:!0,n.deflateFactory=n.deflateFactory||Uy.createDeflate,n.bitDepth=n.bitDepth||8,n.colorType=typeof n.colorType=="number"?n.colorType:Mt.COLORTYPE_COLOR_ALPHA,n.inputColorType=typeof n.inputColorType=="number"?n.inputColorType:Mt.COLORTYPE_COLOR_ALPHA,[Mt.COLORTYPE_GRAYSCALE,Mt.COLORTYPE_COLOR,Mt.COLORTYPE_COLOR_ALPHA,Mt.COLORTYPE_ALPHA].indexOf(n.colorType)===-1)throw new Error("option color type:"+n.colorType+" is not supported at present");if([Mt.COLORTYPE_GRAYSCALE,Mt.COLORTYPE_COLOR,Mt.COLORTYPE_COLOR_ALPHA,Mt.COLORTYPE_ALPHA].indexOf(n.inputColorType)===-1)throw new Error("option input color type:"+n.inputColorType+" is not supported at present");if(n.bitDepth!==8&&n.bitDepth!==16)throw new Error("option bit depth:"+n.bitDepth+" is not supported at present")};Zn.prototype.getDeflateOptions=function(){return{chunkSize:this._options.deflateChunkSize,level:this._options.deflateLevel,strategy:this._options.deflateStrategy}};Zn.prototype.createDeflate=function(){return this._options.deflateFactory(this.getDeflateOptions())};Zn.prototype.filterData=function(n,e,t){let i=Ly(n,e,t,this._options),s=Mt.COLORTYPE_TO_BPP_MAP[this._options.colorType];return Iy(i,e,t,this._options,s)};Zn.prototype._packChunk=function(n,e){let t=e?e.length:0,i=Buffer.alloc(t+12);return i.writeUInt32BE(t,0),i.writeUInt32BE(n,4),e&&e.copy(i,8),i.writeInt32BE(Py.crc32(i.slice(4,i.length-4)),i.length-4),i};Zn.prototype.packGAMA=function(n){let e=Buffer.alloc(4);return e.writeUInt32BE(Math.floor(n*Mt.GAMMA_DIVISION),0),this._packChunk(Mt.TYPE_gAMA,e)};Zn.prototype.packIHDR=function(n,e){let t=Buffer.alloc(13);return t.writeUInt32BE(n,0),t.writeUInt32BE(e,4),t[8]=this._options.bitDepth,t[9]=this._options.colorType,t[10]=0,t[11]=0,t[12]=0,this._packChunk(Mt.TYPE_IHDR,t)};Zn.prototype.packIDAT=function(n){return this._packChunk(Mt.TYPE_IDAT,n)};Zn.prototype.packIEND=function(){return this._packChunk(Mt.TYPE_IEND,null)}});var ed=oe((dT,Qf)=>{"use strict";var Ny=require("util"),Kf=require("stream"),Dy=ss(),Oy=Tl(),jf=Qf.exports=function(n){Kf.call(this);let e=n||{};this._packer=new Oy(e),this._deflate=this._packer.createDeflate(),this.readable=!0};Ny.inherits(jf,Kf);jf.prototype.pack=function(n,e,t,i){this.emit("data",Buffer.from(Dy.PNG_SIGNATURE)),this.emit("data",this._packer.packIHDR(e,t)),i&&this.emit("data",this._packer.packGAMA(i));let s=this._packer.filterData(n,e,t);this._deflate.on("error",this.emit.bind(this,"error")),this._deflate.on("data",function(r){this.emit("data",this._packer.packIDAT(r))}.bind(this)),this._deflate.on("end",function(){this.emit("data",this._packer.packIEND()),this.emit("end")}.bind(this)),this._deflate.end(s)}});var od=oe((lr,rd)=>{"use strict";var td=require("assert").ok,rs=require("zlib"),By=require("util"),nd=require("buffer").kMaxLength;function Si(n){if(!(this instanceof Si))return new Si(n);n&&n.chunkSize<rs.Z_MIN_CHUNK&&(n.chunkSize=rs.Z_MIN_CHUNK),rs.Inflate.call(this,n),this._offset=this._offset===void 0?this._outOffset:this._offset,this._buffer=this._buffer||this._outBuffer,n&&n.maxLength!=null&&(this._maxLength=n.maxLength)}function Fy(n){return new Si(n)}function id(n,e){e&&process.nextTick(e),n._handle&&(n._handle.close(),n._handle=null)}Si.prototype._processChunk=function(n,e,t){if(typeof t=="function")return rs.Inflate._processChunk.call(this,n,e,t);let i=this,s=n&&n.length,r=this._chunkSize-this._offset,o=this._maxLength,a=0,l=[],c=0,h;this.on("error",function(g){h=g});function u(g,_){if(i._hadError)return;let m=r-_;if(td(m>=0,"have should not go down"),m>0){let p=i._buffer.slice(i._offset,i._offset+m);if(i._offset+=m,p.length>o&&(p=p.slice(0,o)),l.push(p),c+=p.length,o-=p.length,o===0)return!1}return(_===0||i._offset>=i._chunkSize)&&(r=i._chunkSize,i._offset=0,i._buffer=Buffer.allocUnsafe(i._chunkSize)),_===0?(a+=s-g,s=g,!0):!1}td(this._handle,"zlib binding closed");let f;do f=this._handle.writeSync(e,n,a,s,this._buffer,this._offset,r),f=f||this._writeState;while(!this._hadError&&u(f[0],f[1]));if(this._hadError)throw h;if(c>=nd)throw id(this),new RangeError("Cannot create final Buffer. It would be larger than 0x"+nd.toString(16)+" bytes");let d=Buffer.concat(l,c);return id(this),d};By.inherits(Si,rs.Inflate);function ky(n,e){if(typeof e=="string"&&(e=Buffer.from(e)),!(e instanceof Buffer))throw new TypeError("Not a string or buffer");let t=n._finishFlushFlag;return t==null&&(t=rs.Z_FINISH),n._processChunk(e,t)}function sd(n,e){return ky(new Si(e),n)}rd.exports=lr=sd;lr.Inflate=Si;lr.createInflate=Fy;lr.inflateSync=sd});var Al=oe((pT,ld)=>{"use strict";var ad=ld.exports=function(n){this._buffer=n,this._reads=[]};ad.prototype.read=function(n,e){this._reads.push({length:Math.abs(n),allowLess:n<0,func:e})};ad.prototype.process=function(){for(;this._reads.length>0&&this._buffer.length;){let n=this._reads[0];if(this._buffer.length&&(this._buffer.length>=n.length||n.allowLess)){this._reads.shift();let e=this._buffer;this._buffer=e.slice(n.length),n.func.call(this,e.slice(0,n.length))}else break}if(this._reads.length>0)return new Error("There are some read requests waitng on finished stream");if(this._buffer.length>0)return new Error("unrecognised content at end of stream")}});var hd=oe(cd=>{"use strict";var zy=Al(),Vy=yl();cd.process=function(n,e){let t=[],i=new zy(n);return new Vy(e,{read:i.read.bind(i),write:function(r){t.push(r)},complete:function(){}}).start(),i.process(),Buffer.concat(t)}});var pd=oe((gT,dd)=>{"use strict";var ud=!0,fd=require("zlib"),Hy=od();fd.deflateSync||(ud=!1);var Gy=Al(),Wy=hd(),qy=Sl(),Xy=wl(),Yy=El();dd.exports=function(n,e){if(!ud)throw new Error("To use the sync capability of this library in old node versions, please pin pngjs to v2.3.0");let t;function i(b){t=b}let s;function r(b){s=b}function o(b){s.transColor=b}function a(b){s.palette=b}function l(){s.alpha=!0}let c;function h(b){c=b}let u=[];function f(b){u.push(b)}let d=new Gy(n);if(new qy(e,{read:d.read.bind(d),error:i,metadata:r,gamma:h,palette:a,transColor:o,inflateData:f,simpleTransparency:l}).start(),d.process(),t)throw t;let _=Buffer.concat(u);u.length=0;let m;if(s.interlace)m=fd.inflateSync(_);else{let P=((s.width*s.bpp*s.depth+7>>3)+1)*s.height;m=Hy(_,{chunkSize:P,maxLength:P})}if(_=null,!m||!m.length)throw new Error("bad png - invalid inflate data response");let p=Wy.process(m,s);_=null;let E=Xy.dataToBitMap(p,s);p=null;let x=Yy(E,s);return s.data=x,s.gamma=c||0,s}});var yd=oe((_T,_d)=>{"use strict";var md=!0,gd=require("zlib");gd.deflateSync||(md=!1);var Zy=ss(),Jy=Tl();_d.exports=function(n,e){if(!md)throw new Error("To use the sync capability of this library in old node versions, please pin pngjs to v2.3.0");let t=e||{},i=new Jy(t),s=[];s.push(Buffer.from(Zy.PNG_SIGNATURE)),s.push(i.packIHDR(n.width,n.height)),n.gamma&&s.push(i.packGAMA(n.gamma));let r=i.filterData(n.data,n.width,n.height),o=gd.deflateSync(r,i.getDeflateOptions());if(r=null,!o||!o.length)throw new Error("bad png - invalid compressed data response");return s.push(i.packIDAT(o)),s.push(i.packIEND()),Buffer.concat(s)}});var xd=oe(Cl=>{"use strict";var $y=pd(),Ky=yd();Cl.read=function(n,e){return $y(n,e||{})};Cl.write=function(n,e){return Ky(n,e)}});var Sd=oe(Md=>{"use strict";var jy=require("util"),vd=require("stream"),Qy=Wf(),ex=ed(),tx=xd(),Rt=Md.PNG=function(n){vd.call(this),n=n||{},this.width=n.width|0,this.height=n.height|0,this.data=this.width>0&&this.height>0?Buffer.alloc(4*this.width*this.height):null,n.fill&&this.data&&this.data.fill(0),this.gamma=0,this.readable=this.writable=!0,this._parser=new Qy(n),this._parser.on("error",this.emit.bind(this,"error")),this._parser.on("close",this._handleClose.bind(this)),this._parser.on("metadata",this._metadata.bind(this)),this._parser.on("gamma",this._gamma.bind(this)),this._parser.on("parsed",function(e){this.data=e,this.emit("parsed",e)}.bind(this)),this._packer=new ex(n),this._packer.on("data",this.emit.bind(this,"data")),this._packer.on("end",this.emit.bind(this,"end")),this._parser.on("close",this._handleClose.bind(this)),this._packer.on("error",this.emit.bind(this,"error"))};jy.inherits(Rt,vd);Rt.sync=tx;Rt.prototype.pack=function(){return!this.data||!this.data.length?(this.emit("error","No data provided"),this):(process.nextTick(function(){this._packer.pack(this.data,this.width,this.height,this.gamma)}.bind(this)),this)};Rt.prototype.parse=function(n,e){if(e){let t,i;t=function(s){this.removeListener("error",i),this.data=s,e(null,this)}.bind(this),i=function(s){this.removeListener("parsed",t),e(s,null)}.bind(this),this.once("parsed",t),this.once("error",i)}return this.end(n),this};Rt.prototype.write=function(n){return this._parser.write(n),!0};Rt.prototype.end=function(n){this._parser.end(n)};Rt.prototype._metadata=function(n){this.width=n.width,this.height=n.height,this.emit("metadata",n)};Rt.prototype._gamma=function(n){this.gamma=n};Rt.prototype._handleClose=function(){!this._parser.writable&&!this._packer.readable&&this.emit("close")};Rt.bitblt=function(n,e,t,i,s,r,o,a){if(t|=0,i|=0,s|=0,r|=0,o|=0,a|=0,t>n.width||i>n.height||t+s>n.width||i+r>n.height)throw new Error("bitblt reading outside image");if(o>e.width||a>e.height||o+s>e.width||a+r>e.height)throw new Error("bitblt writing outside image");for(let l=0;l<r;l++)n.data.copy(e.data,(a+l)*e.width+o<<2,(i+l)*n.width+t<<2,(i+l)*n.width+t+s<<2)};Rt.prototype.bitblt=function(n,e,t,i,s,r,o){return Rt.bitblt(this,n,e,t,i,s,r,o),this};Rt.adjustGamma=function(n){if(n.gamma){for(let e=0;e<n.height;e++)for(let t=0;t<n.width;t++){let i=n.width*e+t<<2;for(let s=0;s<3;s++){let r=n.data[i+s]/255;r=Math.pow(r,1/2.2/n.gamma),n.data[i+s]=Math.round(r*255)}}n.gamma=0}};Rt.prototype.adjustGamma=function(){Rt.adjustGamma(this)}});var cr=oe(wi=>{function wd(n){if(typeof n=="number"&&(n=n.toString()),typeof n!="string")throw new Error("Color should be defined as hex string");let e=n.slice().replace("#","").split("");if(e.length<3||e.length===5||e.length>8)throw new Error("Invalid hex color: "+n);(e.length===3||e.length===4)&&(e=Array.prototype.concat.apply([],e.map(function(i){return[i,i]}))),e.length===6&&e.push("F","F");let t=parseInt(e.join(""),16);return{r:t>>24&255,g:t>>16&255,b:t>>8&255,a:t&255,hex:"#"+e.slice(0,6).join("")}}wi.getOptions=function(e){e||(e={}),e.color||(e.color={});let t=typeof e.margin>"u"||e.margin===null||e.margin<0?4:e.margin,i=e.width&&e.width>=21?e.width:void 0,s=e.scale||4;return{width:i,scale:i?4:s,margin:t,color:{dark:wd(e.color.dark||"#000000ff"),light:wd(e.color.light||"#ffffffff")},type:e.type,rendererOpts:e.rendererOpts||{}}};wi.getScale=function(e,t){return t.width&&t.width>=e+t.margin*2?t.width/(e+t.margin*2):t.scale};wi.getImageWidth=function(e,t){let i=wi.getScale(e,t);return Math.floor((e+t.margin*2)*i)};wi.qrToImageData=function(e,t,i){let s=t.modules.size,r=t.modules.data,o=wi.getScale(s,i),a=Math.floor((s+i.margin*2)*o),l=i.margin*o,c=[i.color.light,i.color.dark];for(let h=0;h<a;h++)for(let u=0;u<a;u++){let f=(h*a+u)*4,d=i.color.light;if(h>=l&&u>=l&&h<a-l&&u<a-l){let g=Math.floor((h-l)/o),_=Math.floor((u-l)/o);d=c[r[g*s+_]?1:0]}e[f++]=d.r,e[f++]=d.g,e[f++]=d.b,e[f]=d.a}}});var Ed=oe(dn=>{var nx=require("fs"),ix=Sd().PNG,Rl=cr();dn.render=function(e,t){let i=Rl.getOptions(t),s=i.rendererOpts,r=Rl.getImageWidth(e.modules.size,i);s.width=r,s.height=r;let o=new ix(s);return Rl.qrToImageData(o.data,e,i),o};dn.renderToDataURL=function(e,t,i){typeof i>"u"&&(i=t,t=void 0),dn.renderToBuffer(e,t,function(s,r){s&&i(s);let o="data:image/png;base64,";o+=r.toString("base64"),i(null,o)})};dn.renderToBuffer=function(e,t,i){typeof i>"u"&&(i=t,t=void 0);let s=dn.render(e,t),r=[];s.on("error",i),s.on("data",function(o){r.push(o)}),s.on("end",function(){i(null,Buffer.concat(r))}),s.pack()};dn.renderToFile=function(e,t,i,s){typeof s>"u"&&(s=i,i=void 0);let r=!1,o=(...l)=>{r||(r=!0,s.apply(null,l))},a=nx.createWriteStream(e);a.on("error",o),a.on("close",o),dn.renderToFileStream(a,t,i)};dn.renderToFileStream=function(e,t,i){dn.render(t,i).pack().pipe(e)}});var bd=oe(co=>{var sx=cr(),rx={WW:" ",WB:"\u2584",BB:"\u2588",BW:"\u2580"},ox={BB:" ",BW:"\u2584",WW:"\u2588",WB:"\u2580"};function ax(n,e,t){return n&&e?t.BB:n&&!e?t.BW:!n&&e?t.WB:t.WW}co.render=function(n,e,t){let i=sx.getOptions(e),s=rx;(i.color.dark.hex==="#ffffff"||i.color.light.hex==="#000000")&&(s=ox);let r=n.modules.size,o=n.modules.data,a="",l=Array(r+i.margin*2+1).join(s.WW);l=Array(i.margin/2+1).join(l+`
`);let c=Array(i.margin+1).join(s.WW);a+=l;for(let h=0;h<r;h+=2){a+=c;for(let u=0;u<r;u++){let f=o[h*r+u],d=o[(h+1)*r+u];a+=ax(f,d,s)}a+=c+`
`}return a+=l.slice(0,-1),typeof t=="function"&&t(null,a),a};co.renderToFile=function(e,t,i,s){typeof s>"u"&&(s=i,i=void 0);let r=require("fs"),o=co.render(t,i);r.writeFile(e,o,s)}});var Ad=oe(Td=>{Td.render=function(n,e,t){let i=n.modules.size,s=n.modules.data,r="\x1B[40m  \x1B[0m",o="\x1B[47m  \x1B[0m",a="",l=Array(i+3).join(o),c=Array(2).join(o);a+=l+`
`;for(let h=0;h<i;++h){a+=o;for(let u=0;u<i;u++)a+=s[h*i+u]?r:o;a+=c+`
`}return a+=l+`
`,typeof t=="function"&&t(null,a),a}});var Ld=oe(Pd=>{var lx="\x1B[47m",cx="\x1B[40m",Pl="\x1B[37m",Ll="\x1B[30m",Ei="\x1B[0m",hx=lx+Ll,ux=cx+Pl,fx=function(n,e,t){return{"00":Ei+" "+n,"01":Ei+e+"\u2584"+n,"02":Ei+t+"\u2584"+n,10:Ei+e+"\u2580"+n,11:" ",12:"\u2584",20:Ei+t+"\u2580"+n,21:"\u2580",22:"\u2588"}},Cd=function(n,e,t,i){let s=e+1;if(t>=s||i>=s||i<-1||t<-1)return"0";if(t>=e||i>=e||i<0||t<0)return"1";let r=i*e+t;return n[r]?"2":"1"},Rd=function(n,e,t,i){return Cd(n,e,t,i)+Cd(n,e,t,i+1)};Pd.render=function(n,e,t){let i=n.modules.size,s=n.modules.data,r=!!(e&&e.inverse),o=e&&e.inverse?ux:hx,c=fx(o,r?Ll:Pl,r?Pl:Ll),h=Ei+`
`+o,u=o;for(let f=-1;f<i+1;f+=2){for(let d=-1;d<i;d++)u+=c[Rd(s,i,d,f)];u+=c[Rd(s,i,i,f)]+h}return u+=Ei,typeof t=="function"&&t(null,u),u}});var Ud=oe(Id=>{var dx=Ad(),px=Ld();Id.render=function(n,e,t){return e&&e.small?px.render(n,e,t):dx.render(n,e,t)}});var Ul=oe(Dd=>{var mx=cr();function Nd(n,e){let t=n.a/255,i=e+'="'+n.hex+'"';return t<1?i+" "+e+'-opacity="'+t.toFixed(2).slice(1)+'"':i}function Il(n,e,t){let i=n+e;return typeof t<"u"&&(i+=" "+t),i}function gx(n,e,t){let i="",s=0,r=!1,o=0;for(let a=0;a<n.length;a++){let l=Math.floor(a%e),c=Math.floor(a/e);!l&&!r&&(r=!0),n[a]?(o++,a>0&&l>0&&n[a-1]||(i+=r?Il("M",l+t,.5+c+t):Il("m",s,0),s=0,r=!1),l+1<e&&n[a+1]||(i+=Il("h",o),o=0)):s++}return i}Dd.render=function(e,t,i){let s=mx.getOptions(t),r=e.modules.size,o=e.modules.data,a=r+s.margin*2,l=s.color.light.a?"<path "+Nd(s.color.light,"fill")+' d="M0 0h'+a+"v"+a+'H0z"/>':"",c="<path "+Nd(s.color.dark,"stroke")+' d="'+gx(o,r,s.margin)+'"/>',h='viewBox="0 0 '+a+" "+a+'"',f='<svg xmlns="http://www.w3.org/2000/svg" '+(s.width?'width="'+s.width+'" height="'+s.width+'" ':"")+h+' shape-rendering="crispEdges">'+l+c+`</svg>
`;return typeof i=="function"&&i(null,f),f}});var Od=oe(ho=>{var _x=Ul();ho.render=_x.render;ho.renderToFile=function(e,t,i,s){typeof s>"u"&&(s=i,i=void 0);let r=require("fs"),a='<?xml version="1.0" encoding="utf-8"?><!DOCTYPE svg PUBLIC "-//W3C//DTD SVG 1.1//EN" "http://www.w3.org/Graphics/SVG/1.1/DTD/svg11.dtd">'+ho.render(t,i);r.writeFile(e,a,s)}});var Bd=oe(uo=>{var Nl=cr();function yx(n,e,t){n.clearRect(0,0,e.width,e.height),e.style||(e.style={}),e.height=t,e.width=t,e.style.height=t+"px",e.style.width=t+"px"}function xx(){try{return document.createElement("canvas")}catch{throw new Error("You need to specify a canvas element")}}uo.render=function(e,t,i){let s=i,r=t;typeof s>"u"&&(!t||!t.getContext)&&(s=t,t=void 0),t||(r=xx()),s=Nl.getOptions(s);let o=Nl.getImageWidth(e.modules.size,s),a=r.getContext("2d"),l=a.createImageData(o,o);return Nl.qrToImageData(l.data,e,s),yx(a,r,o),a.putImageData(l,0,0),r};uo.renderToDataURL=function(e,t,i){let s=i;typeof s>"u"&&(!t||!t.getContext)&&(s=t,t=void 0),s||(s={});let r=uo.render(e,t,s),o=s.type||"image/png",a=s.rendererOpts||{};return r.toDataURL(o,a.quality)}});var kd=oe(hr=>{var vx=Za(),Dl=dl(),Fd=Bd(),Mx=Ul();function Ol(n,e,t,i,s){let r=[].slice.call(arguments,1),o=r.length,a=typeof r[o-1]=="function";if(!a&&!vx())throw new Error("Callback required as last argument");if(a){if(o<2)throw new Error("Too few arguments provided");o===2?(s=t,t=e,e=i=void 0):o===3&&(e.getContext&&typeof s>"u"?(s=i,i=void 0):(s=i,i=t,t=e,e=void 0))}else{if(o<1)throw new Error("Too few arguments provided");return o===1?(t=e,e=i=void 0):o===2&&!e.getContext&&(i=t,t=e,e=void 0),new Promise(function(l,c){try{let h=Dl.create(t,i);l(n(h,e,i))}catch(h){c(h)}})}try{let l=Dl.create(t,i);s(null,n(l,e,i))}catch(l){s(l)}}hr.create=Dl.create;hr.toCanvas=Ol.bind(null,Fd.render);hr.toDataURL=Ol.bind(null,Fd.renderToDataURL);hr.toString=Ol.bind(null,function(n,e,t){return Mx.render(n,t)})});var Gd=oe(Jn=>{var zd=Za(),Bl=dl(),Sx=Ed(),Vd=bd(),wx=Ud(),Hd=Od();function ur(n,e,t){if(typeof n>"u")throw new Error("String required as first argument");if(typeof t>"u"&&(t=e,e={}),typeof t!="function")if(zd())e=t||{},t=null;else throw new Error("Callback required as last argument");return{opts:e,cb:t}}function Ex(n){return n.slice((n.lastIndexOf(".")-1>>>0)+2).toLowerCase()}function fo(n){switch(n){case"svg":return Hd;case"txt":case"utf8":return Vd;case"png":case"image/png":default:return Sx}}function bx(n){switch(n){case"svg":return Hd;case"terminal":return wx;case"utf8":default:return Vd}}function fr(n,e,t){if(!t.cb)return new Promise(function(i,s){try{let r=Bl.create(e,t.opts);return n(r,t.opts,function(o,a){return o?s(o):i(a)})}catch(r){s(r)}});try{let i=Bl.create(e,t.opts);return n(i,t.opts,t.cb)}catch(i){t.cb(i)}}Jn.create=Bl.create;Jn.toCanvas=kd().toCanvas;Jn.toString=function(e,t,i){let s=ur(e,t,i),r=s.opts?s.opts.type:void 0,o=bx(r);return fr(o.render,e,s)};Jn.toDataURL=function(e,t,i){let s=ur(e,t,i),r=fo(s.opts.type);return fr(r.renderToDataURL,e,s)};Jn.toBuffer=function(e,t,i){let s=ur(e,t,i),r=fo(s.opts.type);return fr(r.renderToBuffer,e,s)};Jn.toFile=function(e,t,i,s){if(typeof e!="string"||!(typeof t=="string"||typeof t=="object"))throw new Error("Invalid argument");if(arguments.length<3&&!zd())throw new Error("Too few arguments provided");let r=ur(t,i,s),o=r.opts.type||Ex(e),l=fo(o).renderToFile.bind(null,e);return fr(l,t,r)};Jn.toFileStream=function(e,t,i){if(arguments.length<2)throw new Error("Too few arguments provided");let s=ur(t,i,e.emit.bind(e,"error")),o=fo("png").renderToFileStream.bind(null,e);fr(o,t,s)}});var qd=oe((LT,Wd)=>{Wd.exports=Gd()});var mg=require("node:http"),gg=require("node:fs"),_g=require("node:path"),yg=require("node:os"),va=require("node:crypto");var s_=vn(Au(),1),r_=vn(Zr(),1),o_=vn(qi(),1),a_=vn(Ba(),1),l_=vn(za(),1),c_=vn(qa(),1),h_=vn(Kr(),1),Ya=vn(Du(),1);var xg=vn(qd(),1);/**
 * @license
 * Copyright 2010-2023 Three.js Authors
 * SPDX-License-Identifier: MIT
 */var jc="160";var Tx=0,Xd=1,Ax=2;var mm=1,Cx=2,Ln=3,oi=0,Bt=1,Un=2;var ii=0,Ts=1,Yd=2,Zd=3,Jd=4,Rx=5,Pi=100,Px=101,Lx=102,$d=103,Kd=104,Ix=200,Ux=201,Nx=202,Dx=203,mc=204,gc=205,Ox=206,Bx=207,Fx=208,kx=209,zx=210,Vx=211,Hx=212,Gx=213,Wx=214,qx=0,Xx=1,Yx=2,Fo=3,Zx=4,Jx=5,$x=6,Kx=7,gm=0,jx=1,Qx=2,si=0,ev=1,tv=2,nv=3,iv=4,sv=5,rv=6;var _m=300,Rs=301,Ps=302,_c=303,yc=304,sa=306,xc=1e3,rn=1001,vc=1002,Lt=1003,jd=1004;var Fl=1005;var $t=1006,ov=1007;var vr=1008;var ri=1009,av=1010,lv=1011,Qc=1012,ym=1013,ti=1014,ni=1015,Mr=1016,xm=1017,vm=1018,Ii=1020,cv=1021,on=1023,hv=1024,uv=1025,Ui=1026,Ls=1027,fv=1028,Mm=1029,dv=1030,Sm=1031,wm=1033,kl=33776,zl=33777,Vl=33778,Hl=33779,Qd=35840,ep=35841,tp=35842,np=35843,Em=36196,ip=37492,sp=37496,rp=37808,op=37809,ap=37810,lp=37811,cp=37812,hp=37813,up=37814,fp=37815,dp=37816,pp=37817,mp=37818,gp=37819,_p=37820,yp=37821,Gl=36492,xp=36494,vp=36495,pv=36283,Mp=36284,Sp=36285,wp=36286;var ko=2300,zo=2301,Wl=2302,Ep=2400,bp=2401,Tp=2402;var bm=3e3,Ni=3001,mv=3200,gv=3201,_v=0,yv=1,Kt="",yt="srgb",On="srgb-linear",eh="display-p3",ra="display-p3-linear",Vo="linear",et="srgb",Ho="rec709",Go="p3";var os=7680;var Ap=519,xv=512,vv=513,Mv=514,Tm=515,Sv=516,wv=517,Ev=518,bv=519,Cp=35044;var Rp="300 es",Mc=1035,Nn=2e3,Wo=2001,ai=class{addEventListener(e,t){this._listeners===void 0&&(this._listeners={});let i=this._listeners;i[e]===void 0&&(i[e]=[]),i[e].indexOf(t)===-1&&i[e].push(t)}hasEventListener(e,t){if(this._listeners===void 0)return!1;let i=this._listeners;return i[e]!==void 0&&i[e].indexOf(t)!==-1}removeEventListener(e,t){if(this._listeners===void 0)return;let s=this._listeners[e];if(s!==void 0){let r=s.indexOf(t);r!==-1&&s.splice(r,1)}}dispatchEvent(e){if(this._listeners===void 0)return;let i=this._listeners[e.type];if(i!==void 0){e.target=this;let s=i.slice(0);for(let r=0,o=s.length;r<o;r++)s[r].call(this,e);e.target=null}}},St=["00","01","02","03","04","05","06","07","08","09","0a","0b","0c","0d","0e","0f","10","11","12","13","14","15","16","17","18","19","1a","1b","1c","1d","1e","1f","20","21","22","23","24","25","26","27","28","29","2a","2b","2c","2d","2e","2f","30","31","32","33","34","35","36","37","38","39","3a","3b","3c","3d","3e","3f","40","41","42","43","44","45","46","47","48","49","4a","4b","4c","4d","4e","4f","50","51","52","53","54","55","56","57","58","59","5a","5b","5c","5d","5e","5f","60","61","62","63","64","65","66","67","68","69","6a","6b","6c","6d","6e","6f","70","71","72","73","74","75","76","77","78","79","7a","7b","7c","7d","7e","7f","80","81","82","83","84","85","86","87","88","89","8a","8b","8c","8d","8e","8f","90","91","92","93","94","95","96","97","98","99","9a","9b","9c","9d","9e","9f","a0","a1","a2","a3","a4","a5","a6","a7","a8","a9","aa","ab","ac","ad","ae","af","b0","b1","b2","b3","b4","b5","b6","b7","b8","b9","ba","bb","bc","bd","be","bf","c0","c1","c2","c3","c4","c5","c6","c7","c8","c9","ca","cb","cc","cd","ce","cf","d0","d1","d2","d3","d4","d5","d6","d7","d8","d9","da","db","dc","dd","de","df","e0","e1","e2","e3","e4","e5","e6","e7","e8","e9","ea","eb","ec","ed","ee","ef","f0","f1","f2","f3","f4","f5","f6","f7","f8","f9","fa","fb","fc","fd","fe","ff"];var ql=Math.PI/180,Sc=180/Math.PI;function Tr(){let n=Math.random()*4294967295|0,e=Math.random()*4294967295|0,t=Math.random()*4294967295|0,i=Math.random()*4294967295|0;return(St[n&255]+St[n>>8&255]+St[n>>16&255]+St[n>>24&255]+"-"+St[e&255]+St[e>>8&255]+"-"+St[e>>16&15|64]+St[e>>24&255]+"-"+St[t&63|128]+St[t>>8&255]+"-"+St[t>>16&255]+St[t>>24&255]+St[i&255]+St[i>>8&255]+St[i>>16&255]+St[i>>24&255]).toLowerCase()}function It(n,e,t){return Math.max(e,Math.min(t,n))}function Tv(n,e){return(n%e+e)%e}function Xl(n,e,t){return(1-t)*n+t*e}function Pp(n){return(n&n-1)===0&&n!==0}function wc(n){return Math.pow(2,Math.floor(Math.log(n)/Math.LN2))}function dr(n,e){switch(e.constructor){case Float32Array:return n;case Uint32Array:return n/4294967295;case Uint16Array:return n/65535;case Uint8Array:return n/255;case Int32Array:return Math.max(n/2147483647,-1);case Int16Array:return Math.max(n/32767,-1);case Int8Array:return Math.max(n/127,-1);default:throw new Error("Invalid component type.")}}function Ot(n,e){switch(e.constructor){case Float32Array:return n;case Uint32Array:return Math.round(n*4294967295);case Uint16Array:return Math.round(n*65535);case Uint8Array:return Math.round(n*255);case Int32Array:return Math.round(n*2147483647);case Int16Array:return Math.round(n*32767);case Int8Array:return Math.round(n*127);default:throw new Error("Invalid component type.")}}var Ze=class n{constructor(e=0,t=0){n.prototype.isVector2=!0,this.x=e,this.y=t}get width(){return this.x}set width(e){this.x=e}get height(){return this.y}set height(e){this.y=e}set(e,t){return this.x=e,this.y=t,this}setScalar(e){return this.x=e,this.y=e,this}setX(e){return this.x=e,this}setY(e){return this.y=e,this}setComponent(e,t){switch(e){case 0:this.x=t;break;case 1:this.y=t;break;default:throw new Error("index is out of range: "+e)}return this}getComponent(e){switch(e){case 0:return this.x;case 1:return this.y;default:throw new Error("index is out of range: "+e)}}clone(){return new this.constructor(this.x,this.y)}copy(e){return this.x=e.x,this.y=e.y,this}add(e){return this.x+=e.x,this.y+=e.y,this}addScalar(e){return this.x+=e,this.y+=e,this}addVectors(e,t){return this.x=e.x+t.x,this.y=e.y+t.y,this}addScaledVector(e,t){return this.x+=e.x*t,this.y+=e.y*t,this}sub(e){return this.x-=e.x,this.y-=e.y,this}subScalar(e){return this.x-=e,this.y-=e,this}subVectors(e,t){return this.x=e.x-t.x,this.y=e.y-t.y,this}multiply(e){return this.x*=e.x,this.y*=e.y,this}multiplyScalar(e){return this.x*=e,this.y*=e,this}divide(e){return this.x/=e.x,this.y/=e.y,this}divideScalar(e){return this.multiplyScalar(1/e)}applyMatrix3(e){let t=this.x,i=this.y,s=e.elements;return this.x=s[0]*t+s[3]*i+s[6],this.y=s[1]*t+s[4]*i+s[7],this}min(e){return this.x=Math.min(this.x,e.x),this.y=Math.min(this.y,e.y),this}max(e){return this.x=Math.max(this.x,e.x),this.y=Math.max(this.y,e.y),this}clamp(e,t){return this.x=Math.max(e.x,Math.min(t.x,this.x)),this.y=Math.max(e.y,Math.min(t.y,this.y)),this}clampScalar(e,t){return this.x=Math.max(e,Math.min(t,this.x)),this.y=Math.max(e,Math.min(t,this.y)),this}clampLength(e,t){let i=this.length();return this.divideScalar(i||1).multiplyScalar(Math.max(e,Math.min(t,i)))}floor(){return this.x=Math.floor(this.x),this.y=Math.floor(this.y),this}ceil(){return this.x=Math.ceil(this.x),this.y=Math.ceil(this.y),this}round(){return this.x=Math.round(this.x),this.y=Math.round(this.y),this}roundToZero(){return this.x=Math.trunc(this.x),this.y=Math.trunc(this.y),this}negate(){return this.x=-this.x,this.y=-this.y,this}dot(e){return this.x*e.x+this.y*e.y}cross(e){return this.x*e.y-this.y*e.x}lengthSq(){return this.x*this.x+this.y*this.y}length(){return Math.sqrt(this.x*this.x+this.y*this.y)}manhattanLength(){return Math.abs(this.x)+Math.abs(this.y)}normalize(){return this.divideScalar(this.length()||1)}angle(){return Math.atan2(-this.y,-this.x)+Math.PI}angleTo(e){let t=Math.sqrt(this.lengthSq()*e.lengthSq());if(t===0)return Math.PI/2;let i=this.dot(e)/t;return Math.acos(It(i,-1,1))}distanceTo(e){return Math.sqrt(this.distanceToSquared(e))}distanceToSquared(e){let t=this.x-e.x,i=this.y-e.y;return t*t+i*i}manhattanDistanceTo(e){return Math.abs(this.x-e.x)+Math.abs(this.y-e.y)}setLength(e){return this.normalize().multiplyScalar(e)}lerp(e,t){return this.x+=(e.x-this.x)*t,this.y+=(e.y-this.y)*t,this}lerpVectors(e,t,i){return this.x=e.x+(t.x-e.x)*i,this.y=e.y+(t.y-e.y)*i,this}equals(e){return e.x===this.x&&e.y===this.y}fromArray(e,t=0){return this.x=e[t],this.y=e[t+1],this}toArray(e=[],t=0){return e[t]=this.x,e[t+1]=this.y,e}fromBufferAttribute(e,t){return this.x=e.getX(t),this.y=e.getY(t),this}rotateAround(e,t){let i=Math.cos(t),s=Math.sin(t),r=this.x-e.x,o=this.y-e.y;return this.x=r*i-o*s+e.x,this.y=r*s+o*i+e.y,this}random(){return this.x=Math.random(),this.y=Math.random(),this}*[Symbol.iterator](){yield this.x,yield this.y}},Fe=class n{constructor(e,t,i,s,r,o,a,l,c){n.prototype.isMatrix3=!0,this.elements=[1,0,0,0,1,0,0,0,1],e!==void 0&&this.set(e,t,i,s,r,o,a,l,c)}set(e,t,i,s,r,o,a,l,c){let h=this.elements;return h[0]=e,h[1]=s,h[2]=a,h[3]=t,h[4]=r,h[5]=l,h[6]=i,h[7]=o,h[8]=c,this}identity(){return this.set(1,0,0,0,1,0,0,0,1),this}copy(e){let t=this.elements,i=e.elements;return t[0]=i[0],t[1]=i[1],t[2]=i[2],t[3]=i[3],t[4]=i[4],t[5]=i[5],t[6]=i[6],t[7]=i[7],t[8]=i[8],this}extractBasis(e,t,i){return e.setFromMatrix3Column(this,0),t.setFromMatrix3Column(this,1),i.setFromMatrix3Column(this,2),this}setFromMatrix4(e){let t=e.elements;return this.set(t[0],t[4],t[8],t[1],t[5],t[9],t[2],t[6],t[10]),this}multiply(e){return this.multiplyMatrices(this,e)}premultiply(e){return this.multiplyMatrices(e,this)}multiplyMatrices(e,t){let i=e.elements,s=t.elements,r=this.elements,o=i[0],a=i[3],l=i[6],c=i[1],h=i[4],u=i[7],f=i[2],d=i[5],g=i[8],_=s[0],m=s[3],p=s[6],E=s[1],x=s[4],b=s[7],P=s[2],A=s[5],T=s[8];return r[0]=o*_+a*E+l*P,r[3]=o*m+a*x+l*A,r[6]=o*p+a*b+l*T,r[1]=c*_+h*E+u*P,r[4]=c*m+h*x+u*A,r[7]=c*p+h*b+u*T,r[2]=f*_+d*E+g*P,r[5]=f*m+d*x+g*A,r[8]=f*p+d*b+g*T,this}multiplyScalar(e){let t=this.elements;return t[0]*=e,t[3]*=e,t[6]*=e,t[1]*=e,t[4]*=e,t[7]*=e,t[2]*=e,t[5]*=e,t[8]*=e,this}determinant(){let e=this.elements,t=e[0],i=e[1],s=e[2],r=e[3],o=e[4],a=e[5],l=e[6],c=e[7],h=e[8];return t*o*h-t*a*c-i*r*h+i*a*l+s*r*c-s*o*l}invert(){let e=this.elements,t=e[0],i=e[1],s=e[2],r=e[3],o=e[4],a=e[5],l=e[6],c=e[7],h=e[8],u=h*o-a*c,f=a*l-h*r,d=c*r-o*l,g=t*u+i*f+s*d;if(g===0)return this.set(0,0,0,0,0,0,0,0,0);let _=1/g;return e[0]=u*_,e[1]=(s*c-h*i)*_,e[2]=(a*i-s*o)*_,e[3]=f*_,e[4]=(h*t-s*l)*_,e[5]=(s*r-a*t)*_,e[6]=d*_,e[7]=(i*l-c*t)*_,e[8]=(o*t-i*r)*_,this}transpose(){let e,t=this.elements;return e=t[1],t[1]=t[3],t[3]=e,e=t[2],t[2]=t[6],t[6]=e,e=t[5],t[5]=t[7],t[7]=e,this}getNormalMatrix(e){return this.setFromMatrix4(e).invert().transpose()}transposeIntoArray(e){let t=this.elements;return e[0]=t[0],e[1]=t[3],e[2]=t[6],e[3]=t[1],e[4]=t[4],e[5]=t[7],e[6]=t[2],e[7]=t[5],e[8]=t[8],this}setUvTransform(e,t,i,s,r,o,a){let l=Math.cos(r),c=Math.sin(r);return this.set(i*l,i*c,-i*(l*o+c*a)+o+e,-s*c,s*l,-s*(-c*o+l*a)+a+t,0,0,1),this}scale(e,t){return this.premultiply(Yl.makeScale(e,t)),this}rotate(e){return this.premultiply(Yl.makeRotation(-e)),this}translate(e,t){return this.premultiply(Yl.makeTranslation(e,t)),this}makeTranslation(e,t){return e.isVector2?this.set(1,0,e.x,0,1,e.y,0,0,1):this.set(1,0,e,0,1,t,0,0,1),this}makeRotation(e){let t=Math.cos(e),i=Math.sin(e);return this.set(t,-i,0,i,t,0,0,0,1),this}makeScale(e,t){return this.set(e,0,0,0,t,0,0,0,1),this}equals(e){let t=this.elements,i=e.elements;for(let s=0;s<9;s++)if(t[s]!==i[s])return!1;return!0}fromArray(e,t=0){for(let i=0;i<9;i++)this.elements[i]=e[i+t];return this}toArray(e=[],t=0){let i=this.elements;return e[t]=i[0],e[t+1]=i[1],e[t+2]=i[2],e[t+3]=i[3],e[t+4]=i[4],e[t+5]=i[5],e[t+6]=i[6],e[t+7]=i[7],e[t+8]=i[8],e}clone(){return new this.constructor().fromArray(this.elements)}},Yl=new Fe;function Am(n){for(let e=n.length-1;e>=0;--e)if(n[e]>=65535)return!0;return!1}function qo(n){return document.createElementNS("http://www.w3.org/1999/xhtml",n)}function Av(){let n=qo("canvas");return n.style.display="block",n}var Lp={};function yr(n){n in Lp||(Lp[n]=!0,console.warn(n))}var Ip=new Fe().set(.8224621,.177538,0,.0331941,.9668058,0,.0170827,.0723974,.9105199),Up=new Fe().set(1.2249401,-.2249404,0,-.0420569,1.0420571,0,-.0196376,-.0786361,1.0982735),po={[On]:{transfer:Vo,primaries:Ho,toReference:n=>n,fromReference:n=>n},[yt]:{transfer:et,primaries:Ho,toReference:n=>n.convertSRGBToLinear(),fromReference:n=>n.convertLinearToSRGB()},[ra]:{transfer:Vo,primaries:Go,toReference:n=>n.applyMatrix3(Up),fromReference:n=>n.applyMatrix3(Ip)},[eh]:{transfer:et,primaries:Go,toReference:n=>n.convertSRGBToLinear().applyMatrix3(Up),fromReference:n=>n.applyMatrix3(Ip).convertLinearToSRGB()}},Cv=new Set([On,ra]),Ye={enabled:!0,_workingColorSpace:On,get workingColorSpace(){return this._workingColorSpace},set workingColorSpace(n){if(!Cv.has(n))throw new Error(`Unsupported working color space, "${n}".`);this._workingColorSpace=n},convert:function(n,e,t){if(this.enabled===!1||e===t||!e||!t)return n;let i=po[e].toReference,s=po[t].fromReference;return s(i(n))},fromWorkingColorSpace:function(n,e){return this.convert(n,this._workingColorSpace,e)},toWorkingColorSpace:function(n,e){return this.convert(n,e,this._workingColorSpace)},getPrimaries:function(n){return po[n].primaries},getTransfer:function(n){return n===Kt?Vo:po[n].transfer}};function As(n){return n<.04045?n*.0773993808:Math.pow(n*.9478672986+.0521327014,2.4)}function Zl(n){return n<.0031308?n*12.92:1.055*Math.pow(n,.41666)-.055}var as,Xo=class{static getDataURL(e){if(/^data:/i.test(e.src)||typeof HTMLCanvasElement>"u")return e.src;let t;if(e instanceof HTMLCanvasElement)t=e;else{as===void 0&&(as=qo("canvas")),as.width=e.width,as.height=e.height;let i=as.getContext("2d");e instanceof ImageData?i.putImageData(e,0,0):i.drawImage(e,0,0,e.width,e.height),t=as}return t.width>2048||t.height>2048?(console.warn("THREE.ImageUtils.getDataURL: Image converted to jpg for performance reasons",e),t.toDataURL("image/jpeg",.6)):t.toDataURL("image/png")}static sRGBToLinear(e){if(typeof HTMLImageElement<"u"&&e instanceof HTMLImageElement||typeof HTMLCanvasElement<"u"&&e instanceof HTMLCanvasElement||typeof ImageBitmap<"u"&&e instanceof ImageBitmap){let t=qo("canvas");t.width=e.width,t.height=e.height;let i=t.getContext("2d");i.drawImage(e,0,0,e.width,e.height);let s=i.getImageData(0,0,e.width,e.height),r=s.data;for(let o=0;o<r.length;o++)r[o]=As(r[o]/255)*255;return i.putImageData(s,0,0),t}else if(e.data){let t=e.data.slice(0);for(let i=0;i<t.length;i++)t instanceof Uint8Array||t instanceof Uint8ClampedArray?t[i]=Math.floor(As(t[i]/255)*255):t[i]=As(t[i]);return{data:t,width:e.width,height:e.height}}else return console.warn("THREE.ImageUtils.sRGBToLinear(): Unsupported image type. No color space conversion applied."),e}},Rv=0,Yo=class{constructor(e=null){this.isSource=!0,Object.defineProperty(this,"id",{value:Rv++}),this.uuid=Tr(),this.data=e,this.version=0}set needsUpdate(e){e===!0&&this.version++}toJSON(e){let t=e===void 0||typeof e=="string";if(!t&&e.images[this.uuid]!==void 0)return e.images[this.uuid];let i={uuid:this.uuid,url:""},s=this.data;if(s!==null){let r;if(Array.isArray(s)){r=[];for(let o=0,a=s.length;o<a;o++)s[o].isDataTexture?r.push(Jl(s[o].image)):r.push(Jl(s[o]))}else r=Jl(s);i.url=r}return t||(e.images[this.uuid]=i),i}};function Jl(n){return typeof HTMLImageElement<"u"&&n instanceof HTMLImageElement||typeof HTMLCanvasElement<"u"&&n instanceof HTMLCanvasElement||typeof ImageBitmap<"u"&&n instanceof ImageBitmap?Xo.getDataURL(n):n.data?{data:Array.from(n.data),width:n.width,height:n.height,type:n.data.constructor.name}:(console.warn("THREE.Texture: Unable to serialize Texture."),{})}var Pv=0,an=class n extends ai{constructor(e=n.DEFAULT_IMAGE,t=n.DEFAULT_MAPPING,i=rn,s=rn,r=$t,o=vr,a=on,l=ri,c=n.DEFAULT_ANISOTROPY,h=Kt){super(),this.isTexture=!0,Object.defineProperty(this,"id",{value:Pv++}),this.uuid=Tr(),this.name="",this.source=new Yo(e),this.mipmaps=[],this.mapping=t,this.channel=0,this.wrapS=i,this.wrapT=s,this.magFilter=r,this.minFilter=o,this.anisotropy=c,this.format=a,this.internalFormat=null,this.type=l,this.offset=new Ze(0,0),this.repeat=new Ze(1,1),this.center=new Ze(0,0),this.rotation=0,this.matrixAutoUpdate=!0,this.matrix=new Fe,this.generateMipmaps=!0,this.premultiplyAlpha=!1,this.flipY=!0,this.unpackAlignment=4,typeof h=="string"?this.colorSpace=h:(yr("THREE.Texture: Property .encoding has been replaced by .colorSpace."),this.colorSpace=h===Ni?yt:Kt),this.userData={},this.version=0,this.onUpdate=null,this.isRenderTargetTexture=!1,this.needsPMREMUpdate=!1}get image(){return this.source.data}set image(e=null){this.source.data=e}updateMatrix(){this.matrix.setUvTransform(this.offset.x,this.offset.y,this.repeat.x,this.repeat.y,this.rotation,this.center.x,this.center.y)}clone(){return new this.constructor().copy(this)}copy(e){return this.name=e.name,this.source=e.source,this.mipmaps=e.mipmaps.slice(0),this.mapping=e.mapping,this.channel=e.channel,this.wrapS=e.wrapS,this.wrapT=e.wrapT,this.magFilter=e.magFilter,this.minFilter=e.minFilter,this.anisotropy=e.anisotropy,this.format=e.format,this.internalFormat=e.internalFormat,this.type=e.type,this.offset.copy(e.offset),this.repeat.copy(e.repeat),this.center.copy(e.center),this.rotation=e.rotation,this.matrixAutoUpdate=e.matrixAutoUpdate,this.matrix.copy(e.matrix),this.generateMipmaps=e.generateMipmaps,this.premultiplyAlpha=e.premultiplyAlpha,this.flipY=e.flipY,this.unpackAlignment=e.unpackAlignment,this.colorSpace=e.colorSpace,this.userData=JSON.parse(JSON.stringify(e.userData)),this.needsUpdate=!0,this}toJSON(e){let t=e===void 0||typeof e=="string";if(!t&&e.textures[this.uuid]!==void 0)return e.textures[this.uuid];let i={metadata:{version:4.6,type:"Texture",generator:"Texture.toJSON"},uuid:this.uuid,name:this.name,image:this.source.toJSON(e).uuid,mapping:this.mapping,channel:this.channel,repeat:[this.repeat.x,this.repeat.y],offset:[this.offset.x,this.offset.y],center:[this.center.x,this.center.y],rotation:this.rotation,wrap:[this.wrapS,this.wrapT],format:this.format,internalFormat:this.internalFormat,type:this.type,colorSpace:this.colorSpace,minFilter:this.minFilter,magFilter:this.magFilter,anisotropy:this.anisotropy,flipY:this.flipY,generateMipmaps:this.generateMipmaps,premultiplyAlpha:this.premultiplyAlpha,unpackAlignment:this.unpackAlignment};return Object.keys(this.userData).length>0&&(i.userData=this.userData),t||(e.textures[this.uuid]=i),i}dispose(){this.dispatchEvent({type:"dispose"})}transformUv(e){if(this.mapping!==_m)return e;if(e.applyMatrix3(this.matrix),e.x<0||e.x>1)switch(this.wrapS){case xc:e.x=e.x-Math.floor(e.x);break;case rn:e.x=e.x<0?0:1;break;case vc:Math.abs(Math.floor(e.x)%2)===1?e.x=Math.ceil(e.x)-e.x:e.x=e.x-Math.floor(e.x);break}if(e.y<0||e.y>1)switch(this.wrapT){case xc:e.y=e.y-Math.floor(e.y);break;case rn:e.y=e.y<0?0:1;break;case vc:Math.abs(Math.floor(e.y)%2)===1?e.y=Math.ceil(e.y)-e.y:e.y=e.y-Math.floor(e.y);break}return this.flipY&&(e.y=1-e.y),e}set needsUpdate(e){e===!0&&(this.version++,this.source.needsUpdate=!0)}get encoding(){return yr("THREE.Texture: Property .encoding has been replaced by .colorSpace."),this.colorSpace===yt?Ni:bm}set encoding(e){yr("THREE.Texture: Property .encoding has been replaced by .colorSpace."),this.colorSpace=e===Ni?yt:Kt}};an.DEFAULT_IMAGE=null;an.DEFAULT_MAPPING=_m;an.DEFAULT_ANISOTROPY=1;var xt=class n{constructor(e=0,t=0,i=0,s=1){n.prototype.isVector4=!0,this.x=e,this.y=t,this.z=i,this.w=s}get width(){return this.z}set width(e){this.z=e}get height(){return this.w}set height(e){this.w=e}set(e,t,i,s){return this.x=e,this.y=t,this.z=i,this.w=s,this}setScalar(e){return this.x=e,this.y=e,this.z=e,this.w=e,this}setX(e){return this.x=e,this}setY(e){return this.y=e,this}setZ(e){return this.z=e,this}setW(e){return this.w=e,this}setComponent(e,t){switch(e){case 0:this.x=t;break;case 1:this.y=t;break;case 2:this.z=t;break;case 3:this.w=t;break;default:throw new Error("index is out of range: "+e)}return this}getComponent(e){switch(e){case 0:return this.x;case 1:return this.y;case 2:return this.z;case 3:return this.w;default:throw new Error("index is out of range: "+e)}}clone(){return new this.constructor(this.x,this.y,this.z,this.w)}copy(e){return this.x=e.x,this.y=e.y,this.z=e.z,this.w=e.w!==void 0?e.w:1,this}add(e){return this.x+=e.x,this.y+=e.y,this.z+=e.z,this.w+=e.w,this}addScalar(e){return this.x+=e,this.y+=e,this.z+=e,this.w+=e,this}addVectors(e,t){return this.x=e.x+t.x,this.y=e.y+t.y,this.z=e.z+t.z,this.w=e.w+t.w,this}addScaledVector(e,t){return this.x+=e.x*t,this.y+=e.y*t,this.z+=e.z*t,this.w+=e.w*t,this}sub(e){return this.x-=e.x,this.y-=e.y,this.z-=e.z,this.w-=e.w,this}subScalar(e){return this.x-=e,this.y-=e,this.z-=e,this.w-=e,this}subVectors(e,t){return this.x=e.x-t.x,this.y=e.y-t.y,this.z=e.z-t.z,this.w=e.w-t.w,this}multiply(e){return this.x*=e.x,this.y*=e.y,this.z*=e.z,this.w*=e.w,this}multiplyScalar(e){return this.x*=e,this.y*=e,this.z*=e,this.w*=e,this}applyMatrix4(e){let t=this.x,i=this.y,s=this.z,r=this.w,o=e.elements;return this.x=o[0]*t+o[4]*i+o[8]*s+o[12]*r,this.y=o[1]*t+o[5]*i+o[9]*s+o[13]*r,this.z=o[2]*t+o[6]*i+o[10]*s+o[14]*r,this.w=o[3]*t+o[7]*i+o[11]*s+o[15]*r,this}divideScalar(e){return this.multiplyScalar(1/e)}setAxisAngleFromQuaternion(e){this.w=2*Math.acos(e.w);let t=Math.sqrt(1-e.w*e.w);return t<1e-4?(this.x=1,this.y=0,this.z=0):(this.x=e.x/t,this.y=e.y/t,this.z=e.z/t),this}setAxisAngleFromRotationMatrix(e){let t,i,s,r,l=e.elements,c=l[0],h=l[4],u=l[8],f=l[1],d=l[5],g=l[9],_=l[2],m=l[6],p=l[10];if(Math.abs(h-f)<.01&&Math.abs(u-_)<.01&&Math.abs(g-m)<.01){if(Math.abs(h+f)<.1&&Math.abs(u+_)<.1&&Math.abs(g+m)<.1&&Math.abs(c+d+p-3)<.1)return this.set(1,0,0,0),this;t=Math.PI;let x=(c+1)/2,b=(d+1)/2,P=(p+1)/2,A=(h+f)/4,T=(u+_)/4,W=(g+m)/4;return x>b&&x>P?x<.01?(i=0,s=.707106781,r=.707106781):(i=Math.sqrt(x),s=A/i,r=T/i):b>P?b<.01?(i=.707106781,s=0,r=.707106781):(s=Math.sqrt(b),i=A/s,r=W/s):P<.01?(i=.707106781,s=.707106781,r=0):(r=Math.sqrt(P),i=T/r,s=W/r),this.set(i,s,r,t),this}let E=Math.sqrt((m-g)*(m-g)+(u-_)*(u-_)+(f-h)*(f-h));return Math.abs(E)<.001&&(E=1),this.x=(m-g)/E,this.y=(u-_)/E,this.z=(f-h)/E,this.w=Math.acos((c+d+p-1)/2),this}min(e){return this.x=Math.min(this.x,e.x),this.y=Math.min(this.y,e.y),this.z=Math.min(this.z,e.z),this.w=Math.min(this.w,e.w),this}max(e){return this.x=Math.max(this.x,e.x),this.y=Math.max(this.y,e.y),this.z=Math.max(this.z,e.z),this.w=Math.max(this.w,e.w),this}clamp(e,t){return this.x=Math.max(e.x,Math.min(t.x,this.x)),this.y=Math.max(e.y,Math.min(t.y,this.y)),this.z=Math.max(e.z,Math.min(t.z,this.z)),this.w=Math.max(e.w,Math.min(t.w,this.w)),this}clampScalar(e,t){return this.x=Math.max(e,Math.min(t,this.x)),this.y=Math.max(e,Math.min(t,this.y)),this.z=Math.max(e,Math.min(t,this.z)),this.w=Math.max(e,Math.min(t,this.w)),this}clampLength(e,t){let i=this.length();return this.divideScalar(i||1).multiplyScalar(Math.max(e,Math.min(t,i)))}floor(){return this.x=Math.floor(this.x),this.y=Math.floor(this.y),this.z=Math.floor(this.z),this.w=Math.floor(this.w),this}ceil(){return this.x=Math.ceil(this.x),this.y=Math.ceil(this.y),this.z=Math.ceil(this.z),this.w=Math.ceil(this.w),this}round(){return this.x=Math.round(this.x),this.y=Math.round(this.y),this.z=Math.round(this.z),this.w=Math.round(this.w),this}roundToZero(){return this.x=Math.trunc(this.x),this.y=Math.trunc(this.y),this.z=Math.trunc(this.z),this.w=Math.trunc(this.w),this}negate(){return this.x=-this.x,this.y=-this.y,this.z=-this.z,this.w=-this.w,this}dot(e){return this.x*e.x+this.y*e.y+this.z*e.z+this.w*e.w}lengthSq(){return this.x*this.x+this.y*this.y+this.z*this.z+this.w*this.w}length(){return Math.sqrt(this.x*this.x+this.y*this.y+this.z*this.z+this.w*this.w)}manhattanLength(){return Math.abs(this.x)+Math.abs(this.y)+Math.abs(this.z)+Math.abs(this.w)}normalize(){return this.divideScalar(this.length()||1)}setLength(e){return this.normalize().multiplyScalar(e)}lerp(e,t){return this.x+=(e.x-this.x)*t,this.y+=(e.y-this.y)*t,this.z+=(e.z-this.z)*t,this.w+=(e.w-this.w)*t,this}lerpVectors(e,t,i){return this.x=e.x+(t.x-e.x)*i,this.y=e.y+(t.y-e.y)*i,this.z=e.z+(t.z-e.z)*i,this.w=e.w+(t.w-e.w)*i,this}equals(e){return e.x===this.x&&e.y===this.y&&e.z===this.z&&e.w===this.w}fromArray(e,t=0){return this.x=e[t],this.y=e[t+1],this.z=e[t+2],this.w=e[t+3],this}toArray(e=[],t=0){return e[t]=this.x,e[t+1]=this.y,e[t+2]=this.z,e[t+3]=this.w,e}fromBufferAttribute(e,t){return this.x=e.getX(t),this.y=e.getY(t),this.z=e.getZ(t),this.w=e.getW(t),this}random(){return this.x=Math.random(),this.y=Math.random(),this.z=Math.random(),this.w=Math.random(),this}*[Symbol.iterator](){yield this.x,yield this.y,yield this.z,yield this.w}},Ec=class extends ai{constructor(e=1,t=1,i={}){super(),this.isRenderTarget=!0,this.width=e,this.height=t,this.depth=1,this.scissor=new xt(0,0,e,t),this.scissorTest=!1,this.viewport=new xt(0,0,e,t);let s={width:e,height:t,depth:1};i.encoding!==void 0&&(yr("THREE.WebGLRenderTarget: option.encoding has been replaced by option.colorSpace."),i.colorSpace=i.encoding===Ni?yt:Kt),i=Object.assign({generateMipmaps:!1,internalFormat:null,minFilter:$t,depthBuffer:!0,stencilBuffer:!1,depthTexture:null,samples:0},i),this.texture=new an(s,i.mapping,i.wrapS,i.wrapT,i.magFilter,i.minFilter,i.format,i.type,i.anisotropy,i.colorSpace),this.texture.isRenderTargetTexture=!0,this.texture.flipY=!1,this.texture.generateMipmaps=i.generateMipmaps,this.texture.internalFormat=i.internalFormat,this.depthBuffer=i.depthBuffer,this.stencilBuffer=i.stencilBuffer,this.depthTexture=i.depthTexture,this.samples=i.samples}setSize(e,t,i=1){(this.width!==e||this.height!==t||this.depth!==i)&&(this.width=e,this.height=t,this.depth=i,this.texture.image.width=e,this.texture.image.height=t,this.texture.image.depth=i,this.dispose()),this.viewport.set(0,0,e,t),this.scissor.set(0,0,e,t)}clone(){return new this.constructor().copy(this)}copy(e){this.width=e.width,this.height=e.height,this.depth=e.depth,this.scissor.copy(e.scissor),this.scissorTest=e.scissorTest,this.viewport.copy(e.viewport),this.texture=e.texture.clone(),this.texture.isRenderTargetTexture=!0;let t=Object.assign({},e.texture.image);return this.texture.source=new Yo(t),this.depthBuffer=e.depthBuffer,this.stencilBuffer=e.stencilBuffer,e.depthTexture!==null&&(this.depthTexture=e.depthTexture.clone()),this.samples=e.samples,this}dispose(){this.dispatchEvent({type:"dispose"})}},Bn=class extends Ec{constructor(e=1,t=1,i={}){super(e,t,i),this.isWebGLRenderTarget=!0}},Zo=class extends an{constructor(e=null,t=1,i=1,s=1){super(null),this.isDataArrayTexture=!0,this.image={data:e,width:t,height:i,depth:s},this.magFilter=Lt,this.minFilter=Lt,this.wrapR=rn,this.generateMipmaps=!1,this.flipY=!1,this.unpackAlignment=1}};var bc=class extends an{constructor(e=null,t=1,i=1,s=1){super(null),this.isData3DTexture=!0,this.image={data:e,width:t,height:i,depth:s},this.magFilter=Lt,this.minFilter=Lt,this.wrapR=rn,this.generateMipmaps=!1,this.flipY=!1,this.unpackAlignment=1}};var li=class{constructor(e=0,t=0,i=0,s=1){this.isQuaternion=!0,this._x=e,this._y=t,this._z=i,this._w=s}static slerpFlat(e,t,i,s,r,o,a){let l=i[s+0],c=i[s+1],h=i[s+2],u=i[s+3],f=r[o+0],d=r[o+1],g=r[o+2],_=r[o+3];if(a===0){e[t+0]=l,e[t+1]=c,e[t+2]=h,e[t+3]=u;return}if(a===1){e[t+0]=f,e[t+1]=d,e[t+2]=g,e[t+3]=_;return}if(u!==_||l!==f||c!==d||h!==g){let m=1-a,p=l*f+c*d+h*g+u*_,E=p>=0?1:-1,x=1-p*p;if(x>Number.EPSILON){let P=Math.sqrt(x),A=Math.atan2(P,p*E);m=Math.sin(m*A)/P,a=Math.sin(a*A)/P}let b=a*E;if(l=l*m+f*b,c=c*m+d*b,h=h*m+g*b,u=u*m+_*b,m===1-a){let P=1/Math.sqrt(l*l+c*c+h*h+u*u);l*=P,c*=P,h*=P,u*=P}}e[t]=l,e[t+1]=c,e[t+2]=h,e[t+3]=u}static multiplyQuaternionsFlat(e,t,i,s,r,o){let a=i[s],l=i[s+1],c=i[s+2],h=i[s+3],u=r[o],f=r[o+1],d=r[o+2],g=r[o+3];return e[t]=a*g+h*u+l*d-c*f,e[t+1]=l*g+h*f+c*u-a*d,e[t+2]=c*g+h*d+a*f-l*u,e[t+3]=h*g-a*u-l*f-c*d,e}get x(){return this._x}set x(e){this._x=e,this._onChangeCallback()}get y(){return this._y}set y(e){this._y=e,this._onChangeCallback()}get z(){return this._z}set z(e){this._z=e,this._onChangeCallback()}get w(){return this._w}set w(e){this._w=e,this._onChangeCallback()}set(e,t,i,s){return this._x=e,this._y=t,this._z=i,this._w=s,this._onChangeCallback(),this}clone(){return new this.constructor(this._x,this._y,this._z,this._w)}copy(e){return this._x=e.x,this._y=e.y,this._z=e.z,this._w=e.w,this._onChangeCallback(),this}setFromEuler(e,t=!0){let i=e._x,s=e._y,r=e._z,o=e._order,a=Math.cos,l=Math.sin,c=a(i/2),h=a(s/2),u=a(r/2),f=l(i/2),d=l(s/2),g=l(r/2);switch(o){case"XYZ":this._x=f*h*u+c*d*g,this._y=c*d*u-f*h*g,this._z=c*h*g+f*d*u,this._w=c*h*u-f*d*g;break;case"YXZ":this._x=f*h*u+c*d*g,this._y=c*d*u-f*h*g,this._z=c*h*g-f*d*u,this._w=c*h*u+f*d*g;break;case"ZXY":this._x=f*h*u-c*d*g,this._y=c*d*u+f*h*g,this._z=c*h*g+f*d*u,this._w=c*h*u-f*d*g;break;case"ZYX":this._x=f*h*u-c*d*g,this._y=c*d*u+f*h*g,this._z=c*h*g-f*d*u,this._w=c*h*u+f*d*g;break;case"YZX":this._x=f*h*u+c*d*g,this._y=c*d*u+f*h*g,this._z=c*h*g-f*d*u,this._w=c*h*u-f*d*g;break;case"XZY":this._x=f*h*u-c*d*g,this._y=c*d*u-f*h*g,this._z=c*h*g+f*d*u,this._w=c*h*u+f*d*g;break;default:console.warn("THREE.Quaternion: .setFromEuler() encountered an unknown order: "+o)}return t===!0&&this._onChangeCallback(),this}setFromAxisAngle(e,t){let i=t/2,s=Math.sin(i);return this._x=e.x*s,this._y=e.y*s,this._z=e.z*s,this._w=Math.cos(i),this._onChangeCallback(),this}setFromRotationMatrix(e){let t=e.elements,i=t[0],s=t[4],r=t[8],o=t[1],a=t[5],l=t[9],c=t[2],h=t[6],u=t[10],f=i+a+u;if(f>0){let d=.5/Math.sqrt(f+1);this._w=.25/d,this._x=(h-l)*d,this._y=(r-c)*d,this._z=(o-s)*d}else if(i>a&&i>u){let d=2*Math.sqrt(1+i-a-u);this._w=(h-l)/d,this._x=.25*d,this._y=(s+o)/d,this._z=(r+c)/d}else if(a>u){let d=2*Math.sqrt(1+a-i-u);this._w=(r-c)/d,this._x=(s+o)/d,this._y=.25*d,this._z=(l+h)/d}else{let d=2*Math.sqrt(1+u-i-a);this._w=(o-s)/d,this._x=(r+c)/d,this._y=(l+h)/d,this._z=.25*d}return this._onChangeCallback(),this}setFromUnitVectors(e,t){let i=e.dot(t)+1;return i<Number.EPSILON?(i=0,Math.abs(e.x)>Math.abs(e.z)?(this._x=-e.y,this._y=e.x,this._z=0,this._w=i):(this._x=0,this._y=-e.z,this._z=e.y,this._w=i)):(this._x=e.y*t.z-e.z*t.y,this._y=e.z*t.x-e.x*t.z,this._z=e.x*t.y-e.y*t.x,this._w=i),this.normalize()}angleTo(e){return 2*Math.acos(Math.abs(It(this.dot(e),-1,1)))}rotateTowards(e,t){let i=this.angleTo(e);if(i===0)return this;let s=Math.min(1,t/i);return this.slerp(e,s),this}identity(){return this.set(0,0,0,1)}invert(){return this.conjugate()}conjugate(){return this._x*=-1,this._y*=-1,this._z*=-1,this._onChangeCallback(),this}dot(e){return this._x*e._x+this._y*e._y+this._z*e._z+this._w*e._w}lengthSq(){return this._x*this._x+this._y*this._y+this._z*this._z+this._w*this._w}length(){return Math.sqrt(this._x*this._x+this._y*this._y+this._z*this._z+this._w*this._w)}normalize(){let e=this.length();return e===0?(this._x=0,this._y=0,this._z=0,this._w=1):(e=1/e,this._x=this._x*e,this._y=this._y*e,this._z=this._z*e,this._w=this._w*e),this._onChangeCallback(),this}multiply(e){return this.multiplyQuaternions(this,e)}premultiply(e){return this.multiplyQuaternions(e,this)}multiplyQuaternions(e,t){let i=e._x,s=e._y,r=e._z,o=e._w,a=t._x,l=t._y,c=t._z,h=t._w;return this._x=i*h+o*a+s*c-r*l,this._y=s*h+o*l+r*a-i*c,this._z=r*h+o*c+i*l-s*a,this._w=o*h-i*a-s*l-r*c,this._onChangeCallback(),this}slerp(e,t){if(t===0)return this;if(t===1)return this.copy(e);let i=this._x,s=this._y,r=this._z,o=this._w,a=o*e._w+i*e._x+s*e._y+r*e._z;if(a<0?(this._w=-e._w,this._x=-e._x,this._y=-e._y,this._z=-e._z,a=-a):this.copy(e),a>=1)return this._w=o,this._x=i,this._y=s,this._z=r,this;let l=1-a*a;if(l<=Number.EPSILON){let d=1-t;return this._w=d*o+t*this._w,this._x=d*i+t*this._x,this._y=d*s+t*this._y,this._z=d*r+t*this._z,this.normalize(),this}let c=Math.sqrt(l),h=Math.atan2(c,a),u=Math.sin((1-t)*h)/c,f=Math.sin(t*h)/c;return this._w=o*u+this._w*f,this._x=i*u+this._x*f,this._y=s*u+this._y*f,this._z=r*u+this._z*f,this._onChangeCallback(),this}slerpQuaternions(e,t,i){return this.copy(e).slerp(t,i)}random(){let e=Math.random(),t=Math.sqrt(1-e),i=Math.sqrt(e),s=2*Math.PI*Math.random(),r=2*Math.PI*Math.random();return this.set(t*Math.cos(s),i*Math.sin(r),i*Math.cos(r),t*Math.sin(s))}equals(e){return e._x===this._x&&e._y===this._y&&e._z===this._z&&e._w===this._w}fromArray(e,t=0){return this._x=e[t],this._y=e[t+1],this._z=e[t+2],this._w=e[t+3],this._onChangeCallback(),this}toArray(e=[],t=0){return e[t]=this._x,e[t+1]=this._y,e[t+2]=this._z,e[t+3]=this._w,e}fromBufferAttribute(e,t){return this._x=e.getX(t),this._y=e.getY(t),this._z=e.getZ(t),this._w=e.getW(t),this._onChangeCallback(),this}toJSON(){return this.toArray()}_onChange(e){return this._onChangeCallback=e,this}_onChangeCallback(){}*[Symbol.iterator](){yield this._x,yield this._y,yield this._z,yield this._w}},R=class n{constructor(e=0,t=0,i=0){n.prototype.isVector3=!0,this.x=e,this.y=t,this.z=i}set(e,t,i){return i===void 0&&(i=this.z),this.x=e,this.y=t,this.z=i,this}setScalar(e){return this.x=e,this.y=e,this.z=e,this}setX(e){return this.x=e,this}setY(e){return this.y=e,this}setZ(e){return this.z=e,this}setComponent(e,t){switch(e){case 0:this.x=t;break;case 1:this.y=t;break;case 2:this.z=t;break;default:throw new Error("index is out of range: "+e)}return this}getComponent(e){switch(e){case 0:return this.x;case 1:return this.y;case 2:return this.z;default:throw new Error("index is out of range: "+e)}}clone(){return new this.constructor(this.x,this.y,this.z)}copy(e){return this.x=e.x,this.y=e.y,this.z=e.z,this}add(e){return this.x+=e.x,this.y+=e.y,this.z+=e.z,this}addScalar(e){return this.x+=e,this.y+=e,this.z+=e,this}addVectors(e,t){return this.x=e.x+t.x,this.y=e.y+t.y,this.z=e.z+t.z,this}addScaledVector(e,t){return this.x+=e.x*t,this.y+=e.y*t,this.z+=e.z*t,this}sub(e){return this.x-=e.x,this.y-=e.y,this.z-=e.z,this}subScalar(e){return this.x-=e,this.y-=e,this.z-=e,this}subVectors(e,t){return this.x=e.x-t.x,this.y=e.y-t.y,this.z=e.z-t.z,this}multiply(e){return this.x*=e.x,this.y*=e.y,this.z*=e.z,this}multiplyScalar(e){return this.x*=e,this.y*=e,this.z*=e,this}multiplyVectors(e,t){return this.x=e.x*t.x,this.y=e.y*t.y,this.z=e.z*t.z,this}applyEuler(e){return this.applyQuaternion(Np.setFromEuler(e))}applyAxisAngle(e,t){return this.applyQuaternion(Np.setFromAxisAngle(e,t))}applyMatrix3(e){let t=this.x,i=this.y,s=this.z,r=e.elements;return this.x=r[0]*t+r[3]*i+r[6]*s,this.y=r[1]*t+r[4]*i+r[7]*s,this.z=r[2]*t+r[5]*i+r[8]*s,this}applyNormalMatrix(e){return this.applyMatrix3(e).normalize()}applyMatrix4(e){let t=this.x,i=this.y,s=this.z,r=e.elements,o=1/(r[3]*t+r[7]*i+r[11]*s+r[15]);return this.x=(r[0]*t+r[4]*i+r[8]*s+r[12])*o,this.y=(r[1]*t+r[5]*i+r[9]*s+r[13])*o,this.z=(r[2]*t+r[6]*i+r[10]*s+r[14])*o,this}applyQuaternion(e){let t=this.x,i=this.y,s=this.z,r=e.x,o=e.y,a=e.z,l=e.w,c=2*(o*s-a*i),h=2*(a*t-r*s),u=2*(r*i-o*t);return this.x=t+l*c+o*u-a*h,this.y=i+l*h+a*c-r*u,this.z=s+l*u+r*h-o*c,this}project(e){return this.applyMatrix4(e.matrixWorldInverse).applyMatrix4(e.projectionMatrix)}unproject(e){return this.applyMatrix4(e.projectionMatrixInverse).applyMatrix4(e.matrixWorld)}transformDirection(e){let t=this.x,i=this.y,s=this.z,r=e.elements;return this.x=r[0]*t+r[4]*i+r[8]*s,this.y=r[1]*t+r[5]*i+r[9]*s,this.z=r[2]*t+r[6]*i+r[10]*s,this.normalize()}divide(e){return this.x/=e.x,this.y/=e.y,this.z/=e.z,this}divideScalar(e){return this.multiplyScalar(1/e)}min(e){return this.x=Math.min(this.x,e.x),this.y=Math.min(this.y,e.y),this.z=Math.min(this.z,e.z),this}max(e){return this.x=Math.max(this.x,e.x),this.y=Math.max(this.y,e.y),this.z=Math.max(this.z,e.z),this}clamp(e,t){return this.x=Math.max(e.x,Math.min(t.x,this.x)),this.y=Math.max(e.y,Math.min(t.y,this.y)),this.z=Math.max(e.z,Math.min(t.z,this.z)),this}clampScalar(e,t){return this.x=Math.max(e,Math.min(t,this.x)),this.y=Math.max(e,Math.min(t,this.y)),this.z=Math.max(e,Math.min(t,this.z)),this}clampLength(e,t){let i=this.length();return this.divideScalar(i||1).multiplyScalar(Math.max(e,Math.min(t,i)))}floor(){return this.x=Math.floor(this.x),this.y=Math.floor(this.y),this.z=Math.floor(this.z),this}ceil(){return this.x=Math.ceil(this.x),this.y=Math.ceil(this.y),this.z=Math.ceil(this.z),this}round(){return this.x=Math.round(this.x),this.y=Math.round(this.y),this.z=Math.round(this.z),this}roundToZero(){return this.x=Math.trunc(this.x),this.y=Math.trunc(this.y),this.z=Math.trunc(this.z),this}negate(){return this.x=-this.x,this.y=-this.y,this.z=-this.z,this}dot(e){return this.x*e.x+this.y*e.y+this.z*e.z}lengthSq(){return this.x*this.x+this.y*this.y+this.z*this.z}length(){return Math.sqrt(this.x*this.x+this.y*this.y+this.z*this.z)}manhattanLength(){return Math.abs(this.x)+Math.abs(this.y)+Math.abs(this.z)}normalize(){return this.divideScalar(this.length()||1)}setLength(e){return this.normalize().multiplyScalar(e)}lerp(e,t){return this.x+=(e.x-this.x)*t,this.y+=(e.y-this.y)*t,this.z+=(e.z-this.z)*t,this}lerpVectors(e,t,i){return this.x=e.x+(t.x-e.x)*i,this.y=e.y+(t.y-e.y)*i,this.z=e.z+(t.z-e.z)*i,this}cross(e){return this.crossVectors(this,e)}crossVectors(e,t){let i=e.x,s=e.y,r=e.z,o=t.x,a=t.y,l=t.z;return this.x=s*l-r*a,this.y=r*o-i*l,this.z=i*a-s*o,this}projectOnVector(e){let t=e.lengthSq();if(t===0)return this.set(0,0,0);let i=e.dot(this)/t;return this.copy(e).multiplyScalar(i)}projectOnPlane(e){return $l.copy(this).projectOnVector(e),this.sub($l)}reflect(e){return this.sub($l.copy(e).multiplyScalar(2*this.dot(e)))}angleTo(e){let t=Math.sqrt(this.lengthSq()*e.lengthSq());if(t===0)return Math.PI/2;let i=this.dot(e)/t;return Math.acos(It(i,-1,1))}distanceTo(e){return Math.sqrt(this.distanceToSquared(e))}distanceToSquared(e){let t=this.x-e.x,i=this.y-e.y,s=this.z-e.z;return t*t+i*i+s*s}manhattanDistanceTo(e){return Math.abs(this.x-e.x)+Math.abs(this.y-e.y)+Math.abs(this.z-e.z)}setFromSpherical(e){return this.setFromSphericalCoords(e.radius,e.phi,e.theta)}setFromSphericalCoords(e,t,i){let s=Math.sin(t)*e;return this.x=s*Math.sin(i),this.y=Math.cos(t)*e,this.z=s*Math.cos(i),this}setFromCylindrical(e){return this.setFromCylindricalCoords(e.radius,e.theta,e.y)}setFromCylindricalCoords(e,t,i){return this.x=e*Math.sin(t),this.y=i,this.z=e*Math.cos(t),this}setFromMatrixPosition(e){let t=e.elements;return this.x=t[12],this.y=t[13],this.z=t[14],this}setFromMatrixScale(e){let t=this.setFromMatrixColumn(e,0).length(),i=this.setFromMatrixColumn(e,1).length(),s=this.setFromMatrixColumn(e,2).length();return this.x=t,this.y=i,this.z=s,this}setFromMatrixColumn(e,t){return this.fromArray(e.elements,t*4)}setFromMatrix3Column(e,t){return this.fromArray(e.elements,t*3)}setFromEuler(e){return this.x=e._x,this.y=e._y,this.z=e._z,this}setFromColor(e){return this.x=e.r,this.y=e.g,this.z=e.b,this}equals(e){return e.x===this.x&&e.y===this.y&&e.z===this.z}fromArray(e,t=0){return this.x=e[t],this.y=e[t+1],this.z=e[t+2],this}toArray(e=[],t=0){return e[t]=this.x,e[t+1]=this.y,e[t+2]=this.z,e}fromBufferAttribute(e,t){return this.x=e.getX(t),this.y=e.getY(t),this.z=e.getZ(t),this}random(){return this.x=Math.random(),this.y=Math.random(),this.z=Math.random(),this}randomDirection(){let e=(Math.random()-.5)*2,t=Math.random()*Math.PI*2,i=Math.sqrt(1-e**2);return this.x=i*Math.cos(t),this.y=i*Math.sin(t),this.z=e,this}*[Symbol.iterator](){yield this.x,yield this.y,yield this.z}},$l=new R,Np=new li,gn=class{constructor(e=new R(1/0,1/0,1/0),t=new R(-1/0,-1/0,-1/0)){this.isBox3=!0,this.min=e,this.max=t}set(e,t){return this.min.copy(e),this.max.copy(t),this}setFromArray(e){this.makeEmpty();for(let t=0,i=e.length;t<i;t+=3)this.expandByPoint(tn.fromArray(e,t));return this}setFromBufferAttribute(e){this.makeEmpty();for(let t=0,i=e.count;t<i;t++)this.expandByPoint(tn.fromBufferAttribute(e,t));return this}setFromPoints(e){this.makeEmpty();for(let t=0,i=e.length;t<i;t++)this.expandByPoint(e[t]);return this}setFromCenterAndSize(e,t){let i=tn.copy(t).multiplyScalar(.5);return this.min.copy(e).sub(i),this.max.copy(e).add(i),this}setFromObject(e,t=!1){return this.makeEmpty(),this.expandByObject(e,t)}clone(){return new this.constructor().copy(this)}copy(e){return this.min.copy(e.min),this.max.copy(e.max),this}makeEmpty(){return this.min.x=this.min.y=this.min.z=1/0,this.max.x=this.max.y=this.max.z=-1/0,this}isEmpty(){return this.max.x<this.min.x||this.max.y<this.min.y||this.max.z<this.min.z}getCenter(e){return this.isEmpty()?e.set(0,0,0):e.addVectors(this.min,this.max).multiplyScalar(.5)}getSize(e){return this.isEmpty()?e.set(0,0,0):e.subVectors(this.max,this.min)}expandByPoint(e){return this.min.min(e),this.max.max(e),this}expandByVector(e){return this.min.sub(e),this.max.add(e),this}expandByScalar(e){return this.min.addScalar(-e),this.max.addScalar(e),this}expandByObject(e,t=!1){e.updateWorldMatrix(!1,!1);let i=e.geometry;if(i!==void 0){let r=i.getAttribute("position");if(t===!0&&r!==void 0&&e.isInstancedMesh!==!0)for(let o=0,a=r.count;o<a;o++)e.isMesh===!0?e.getVertexPosition(o,tn):tn.fromBufferAttribute(r,o),tn.applyMatrix4(e.matrixWorld),this.expandByPoint(tn);else e.boundingBox!==void 0?(e.boundingBox===null&&e.computeBoundingBox(),mo.copy(e.boundingBox)):(i.boundingBox===null&&i.computeBoundingBox(),mo.copy(i.boundingBox)),mo.applyMatrix4(e.matrixWorld),this.union(mo)}let s=e.children;for(let r=0,o=s.length;r<o;r++)this.expandByObject(s[r],t);return this}containsPoint(e){return!(e.x<this.min.x||e.x>this.max.x||e.y<this.min.y||e.y>this.max.y||e.z<this.min.z||e.z>this.max.z)}containsBox(e){return this.min.x<=e.min.x&&e.max.x<=this.max.x&&this.min.y<=e.min.y&&e.max.y<=this.max.y&&this.min.z<=e.min.z&&e.max.z<=this.max.z}getParameter(e,t){return t.set((e.x-this.min.x)/(this.max.x-this.min.x),(e.y-this.min.y)/(this.max.y-this.min.y),(e.z-this.min.z)/(this.max.z-this.min.z))}intersectsBox(e){return!(e.max.x<this.min.x||e.min.x>this.max.x||e.max.y<this.min.y||e.min.y>this.max.y||e.max.z<this.min.z||e.min.z>this.max.z)}intersectsSphere(e){return this.clampPoint(e.center,tn),tn.distanceToSquared(e.center)<=e.radius*e.radius}intersectsPlane(e){let t,i;return e.normal.x>0?(t=e.normal.x*this.min.x,i=e.normal.x*this.max.x):(t=e.normal.x*this.max.x,i=e.normal.x*this.min.x),e.normal.y>0?(t+=e.normal.y*this.min.y,i+=e.normal.y*this.max.y):(t+=e.normal.y*this.max.y,i+=e.normal.y*this.min.y),e.normal.z>0?(t+=e.normal.z*this.min.z,i+=e.normal.z*this.max.z):(t+=e.normal.z*this.max.z,i+=e.normal.z*this.min.z),t<=-e.constant&&i>=-e.constant}intersectsTriangle(e){if(this.isEmpty())return!1;this.getCenter(pr),go.subVectors(this.max,pr),ls.subVectors(e.a,pr),cs.subVectors(e.b,pr),hs.subVectors(e.c,pr),$n.subVectors(cs,ls),Kn.subVectors(hs,cs),bi.subVectors(ls,hs);let t=[0,-$n.z,$n.y,0,-Kn.z,Kn.y,0,-bi.z,bi.y,$n.z,0,-$n.x,Kn.z,0,-Kn.x,bi.z,0,-bi.x,-$n.y,$n.x,0,-Kn.y,Kn.x,0,-bi.y,bi.x,0];return!Kl(t,ls,cs,hs,go)||(t=[1,0,0,0,1,0,0,0,1],!Kl(t,ls,cs,hs,go))?!1:(_o.crossVectors($n,Kn),t=[_o.x,_o.y,_o.z],Kl(t,ls,cs,hs,go))}clampPoint(e,t){return t.copy(e).clamp(this.min,this.max)}distanceToPoint(e){return this.clampPoint(e,tn).distanceTo(e)}getBoundingSphere(e){return this.isEmpty()?e.makeEmpty():(this.getCenter(e.center),e.radius=this.getSize(tn).length()*.5),e}intersect(e){return this.min.max(e.min),this.max.min(e.max),this.isEmpty()&&this.makeEmpty(),this}union(e){return this.min.min(e.min),this.max.max(e.max),this}applyMatrix4(e){return this.isEmpty()?this:(Tn[0].set(this.min.x,this.min.y,this.min.z).applyMatrix4(e),Tn[1].set(this.min.x,this.min.y,this.max.z).applyMatrix4(e),Tn[2].set(this.min.x,this.max.y,this.min.z).applyMatrix4(e),Tn[3].set(this.min.x,this.max.y,this.max.z).applyMatrix4(e),Tn[4].set(this.max.x,this.min.y,this.min.z).applyMatrix4(e),Tn[5].set(this.max.x,this.min.y,this.max.z).applyMatrix4(e),Tn[6].set(this.max.x,this.max.y,this.min.z).applyMatrix4(e),Tn[7].set(this.max.x,this.max.y,this.max.z).applyMatrix4(e),this.setFromPoints(Tn),this)}translate(e){return this.min.add(e),this.max.add(e),this}equals(e){return e.min.equals(this.min)&&e.max.equals(this.max)}},Tn=[new R,new R,new R,new R,new R,new R,new R,new R],tn=new R,mo=new gn,ls=new R,cs=new R,hs=new R,$n=new R,Kn=new R,bi=new R,pr=new R,go=new R,_o=new R,Ti=new R;function Kl(n,e,t,i,s){for(let r=0,o=n.length-3;r<=o;r+=3){Ti.fromArray(n,r);let a=s.x*Math.abs(Ti.x)+s.y*Math.abs(Ti.y)+s.z*Math.abs(Ti.z),l=e.dot(Ti),c=t.dot(Ti),h=i.dot(Ti);if(Math.max(-Math.max(l,c,h),Math.min(l,c,h))>a)return!1}return!0}var Lv=new gn,mr=new R,jl=new R,Sr=class{constructor(e=new R,t=-1){this.isSphere=!0,this.center=e,this.radius=t}set(e,t){return this.center.copy(e),this.radius=t,this}setFromPoints(e,t){let i=this.center;t!==void 0?i.copy(t):Lv.setFromPoints(e).getCenter(i);let s=0;for(let r=0,o=e.length;r<o;r++)s=Math.max(s,i.distanceToSquared(e[r]));return this.radius=Math.sqrt(s),this}copy(e){return this.center.copy(e.center),this.radius=e.radius,this}isEmpty(){return this.radius<0}makeEmpty(){return this.center.set(0,0,0),this.radius=-1,this}containsPoint(e){return e.distanceToSquared(this.center)<=this.radius*this.radius}distanceToPoint(e){return e.distanceTo(this.center)-this.radius}intersectsSphere(e){let t=this.radius+e.radius;return e.center.distanceToSquared(this.center)<=t*t}intersectsBox(e){return e.intersectsSphere(this)}intersectsPlane(e){return Math.abs(e.distanceToPoint(this.center))<=this.radius}clampPoint(e,t){let i=this.center.distanceToSquared(e);return t.copy(e),i>this.radius*this.radius&&(t.sub(this.center).normalize(),t.multiplyScalar(this.radius).add(this.center)),t}getBoundingBox(e){return this.isEmpty()?(e.makeEmpty(),e):(e.set(this.center,this.center),e.expandByScalar(this.radius),e)}applyMatrix4(e){return this.center.applyMatrix4(e),this.radius=this.radius*e.getMaxScaleOnAxis(),this}translate(e){return this.center.add(e),this}expandByPoint(e){if(this.isEmpty())return this.center.copy(e),this.radius=0,this;mr.subVectors(e,this.center);let t=mr.lengthSq();if(t>this.radius*this.radius){let i=Math.sqrt(t),s=(i-this.radius)*.5;this.center.addScaledVector(mr,s/i),this.radius+=s}return this}union(e){return e.isEmpty()?this:this.isEmpty()?(this.copy(e),this):(this.center.equals(e.center)===!0?this.radius=Math.max(this.radius,e.radius):(jl.subVectors(e.center,this.center).setLength(e.radius),this.expandByPoint(mr.copy(e.center).add(jl)),this.expandByPoint(mr.copy(e.center).sub(jl))),this)}equals(e){return e.center.equals(this.center)&&e.radius===this.radius}clone(){return new this.constructor().copy(this)}},An=new R,Ql=new R,yo=new R,jn=new R,ec=new R,xo=new R,tc=new R,wr=class{constructor(e=new R,t=new R(0,0,-1)){this.origin=e,this.direction=t}set(e,t){return this.origin.copy(e),this.direction.copy(t),this}copy(e){return this.origin.copy(e.origin),this.direction.copy(e.direction),this}at(e,t){return t.copy(this.origin).addScaledVector(this.direction,e)}lookAt(e){return this.direction.copy(e).sub(this.origin).normalize(),this}recast(e){return this.origin.copy(this.at(e,An)),this}closestPointToPoint(e,t){t.subVectors(e,this.origin);let i=t.dot(this.direction);return i<0?t.copy(this.origin):t.copy(this.origin).addScaledVector(this.direction,i)}distanceToPoint(e){return Math.sqrt(this.distanceSqToPoint(e))}distanceSqToPoint(e){let t=An.subVectors(e,this.origin).dot(this.direction);return t<0?this.origin.distanceToSquared(e):(An.copy(this.origin).addScaledVector(this.direction,t),An.distanceToSquared(e))}distanceSqToSegment(e,t,i,s){Ql.copy(e).add(t).multiplyScalar(.5),yo.copy(t).sub(e).normalize(),jn.copy(this.origin).sub(Ql);let r=e.distanceTo(t)*.5,o=-this.direction.dot(yo),a=jn.dot(this.direction),l=-jn.dot(yo),c=jn.lengthSq(),h=Math.abs(1-o*o),u,f,d,g;if(h>0)if(u=o*l-a,f=o*a-l,g=r*h,u>=0)if(f>=-g)if(f<=g){let _=1/h;u*=_,f*=_,d=u*(u+o*f+2*a)+f*(o*u+f+2*l)+c}else f=r,u=Math.max(0,-(o*f+a)),d=-u*u+f*(f+2*l)+c;else f=-r,u=Math.max(0,-(o*f+a)),d=-u*u+f*(f+2*l)+c;else f<=-g?(u=Math.max(0,-(-o*r+a)),f=u>0?-r:Math.min(Math.max(-r,-l),r),d=-u*u+f*(f+2*l)+c):f<=g?(u=0,f=Math.min(Math.max(-r,-l),r),d=f*(f+2*l)+c):(u=Math.max(0,-(o*r+a)),f=u>0?r:Math.min(Math.max(-r,-l),r),d=-u*u+f*(f+2*l)+c);else f=o>0?-r:r,u=Math.max(0,-(o*f+a)),d=-u*u+f*(f+2*l)+c;return i&&i.copy(this.origin).addScaledVector(this.direction,u),s&&s.copy(Ql).addScaledVector(yo,f),d}intersectSphere(e,t){An.subVectors(e.center,this.origin);let i=An.dot(this.direction),s=An.dot(An)-i*i,r=e.radius*e.radius;if(s>r)return null;let o=Math.sqrt(r-s),a=i-o,l=i+o;return l<0?null:a<0?this.at(l,t):this.at(a,t)}intersectsSphere(e){return this.distanceSqToPoint(e.center)<=e.radius*e.radius}distanceToPlane(e){let t=e.normal.dot(this.direction);if(t===0)return e.distanceToPoint(this.origin)===0?0:null;let i=-(this.origin.dot(e.normal)+e.constant)/t;return i>=0?i:null}intersectPlane(e,t){let i=this.distanceToPlane(e);return i===null?null:this.at(i,t)}intersectsPlane(e){let t=e.distanceToPoint(this.origin);return t===0||e.normal.dot(this.direction)*t<0}intersectBox(e,t){let i,s,r,o,a,l,c=1/this.direction.x,h=1/this.direction.y,u=1/this.direction.z,f=this.origin;return c>=0?(i=(e.min.x-f.x)*c,s=(e.max.x-f.x)*c):(i=(e.max.x-f.x)*c,s=(e.min.x-f.x)*c),h>=0?(r=(e.min.y-f.y)*h,o=(e.max.y-f.y)*h):(r=(e.max.y-f.y)*h,o=(e.min.y-f.y)*h),i>o||r>s||((r>i||isNaN(i))&&(i=r),(o<s||isNaN(s))&&(s=o),u>=0?(a=(e.min.z-f.z)*u,l=(e.max.z-f.z)*u):(a=(e.max.z-f.z)*u,l=(e.min.z-f.z)*u),i>l||a>s)||((a>i||i!==i)&&(i=a),(l<s||s!==s)&&(s=l),s<0)?null:this.at(i>=0?i:s,t)}intersectsBox(e){return this.intersectBox(e,An)!==null}intersectTriangle(e,t,i,s,r){ec.subVectors(t,e),xo.subVectors(i,e),tc.crossVectors(ec,xo);let o=this.direction.dot(tc),a;if(o>0){if(s)return null;a=1}else if(o<0)a=-1,o=-o;else return null;jn.subVectors(this.origin,e);let l=a*this.direction.dot(xo.crossVectors(jn,xo));if(l<0)return null;let c=a*this.direction.dot(ec.cross(jn));if(c<0||l+c>o)return null;let h=-a*jn.dot(tc);return h<0?null:this.at(h/o,r)}applyMatrix4(e){return this.origin.applyMatrix4(e),this.direction.transformDirection(e),this}equals(e){return e.origin.equals(this.origin)&&e.direction.equals(this.direction)}clone(){return new this.constructor().copy(this)}},Et=class n{constructor(e,t,i,s,r,o,a,l,c,h,u,f,d,g,_,m){n.prototype.isMatrix4=!0,this.elements=[1,0,0,0,0,1,0,0,0,0,1,0,0,0,0,1],e!==void 0&&this.set(e,t,i,s,r,o,a,l,c,h,u,f,d,g,_,m)}set(e,t,i,s,r,o,a,l,c,h,u,f,d,g,_,m){let p=this.elements;return p[0]=e,p[4]=t,p[8]=i,p[12]=s,p[1]=r,p[5]=o,p[9]=a,p[13]=l,p[2]=c,p[6]=h,p[10]=u,p[14]=f,p[3]=d,p[7]=g,p[11]=_,p[15]=m,this}identity(){return this.set(1,0,0,0,0,1,0,0,0,0,1,0,0,0,0,1),this}clone(){return new n().fromArray(this.elements)}copy(e){let t=this.elements,i=e.elements;return t[0]=i[0],t[1]=i[1],t[2]=i[2],t[3]=i[3],t[4]=i[4],t[5]=i[5],t[6]=i[6],t[7]=i[7],t[8]=i[8],t[9]=i[9],t[10]=i[10],t[11]=i[11],t[12]=i[12],t[13]=i[13],t[14]=i[14],t[15]=i[15],this}copyPosition(e){let t=this.elements,i=e.elements;return t[12]=i[12],t[13]=i[13],t[14]=i[14],this}setFromMatrix3(e){let t=e.elements;return this.set(t[0],t[3],t[6],0,t[1],t[4],t[7],0,t[2],t[5],t[8],0,0,0,0,1),this}extractBasis(e,t,i){return e.setFromMatrixColumn(this,0),t.setFromMatrixColumn(this,1),i.setFromMatrixColumn(this,2),this}makeBasis(e,t,i){return this.set(e.x,t.x,i.x,0,e.y,t.y,i.y,0,e.z,t.z,i.z,0,0,0,0,1),this}extractRotation(e){let t=this.elements,i=e.elements,s=1/us.setFromMatrixColumn(e,0).length(),r=1/us.setFromMatrixColumn(e,1).length(),o=1/us.setFromMatrixColumn(e,2).length();return t[0]=i[0]*s,t[1]=i[1]*s,t[2]=i[2]*s,t[3]=0,t[4]=i[4]*r,t[5]=i[5]*r,t[6]=i[6]*r,t[7]=0,t[8]=i[8]*o,t[9]=i[9]*o,t[10]=i[10]*o,t[11]=0,t[12]=0,t[13]=0,t[14]=0,t[15]=1,this}makeRotationFromEuler(e){let t=this.elements,i=e.x,s=e.y,r=e.z,o=Math.cos(i),a=Math.sin(i),l=Math.cos(s),c=Math.sin(s),h=Math.cos(r),u=Math.sin(r);if(e.order==="XYZ"){let f=o*h,d=o*u,g=a*h,_=a*u;t[0]=l*h,t[4]=-l*u,t[8]=c,t[1]=d+g*c,t[5]=f-_*c,t[9]=-a*l,t[2]=_-f*c,t[6]=g+d*c,t[10]=o*l}else if(e.order==="YXZ"){let f=l*h,d=l*u,g=c*h,_=c*u;t[0]=f+_*a,t[4]=g*a-d,t[8]=o*c,t[1]=o*u,t[5]=o*h,t[9]=-a,t[2]=d*a-g,t[6]=_+f*a,t[10]=o*l}else if(e.order==="ZXY"){let f=l*h,d=l*u,g=c*h,_=c*u;t[0]=f-_*a,t[4]=-o*u,t[8]=g+d*a,t[1]=d+g*a,t[5]=o*h,t[9]=_-f*a,t[2]=-o*c,t[6]=a,t[10]=o*l}else if(e.order==="ZYX"){let f=o*h,d=o*u,g=a*h,_=a*u;t[0]=l*h,t[4]=g*c-d,t[8]=f*c+_,t[1]=l*u,t[5]=_*c+f,t[9]=d*c-g,t[2]=-c,t[6]=a*l,t[10]=o*l}else if(e.order==="YZX"){let f=o*l,d=o*c,g=a*l,_=a*c;t[0]=l*h,t[4]=_-f*u,t[8]=g*u+d,t[1]=u,t[5]=o*h,t[9]=-a*h,t[2]=-c*h,t[6]=d*u+g,t[10]=f-_*u}else if(e.order==="XZY"){let f=o*l,d=o*c,g=a*l,_=a*c;t[0]=l*h,t[4]=-u,t[8]=c*h,t[1]=f*u+_,t[5]=o*h,t[9]=d*u-g,t[2]=g*u-d,t[6]=a*h,t[10]=_*u+f}return t[3]=0,t[7]=0,t[11]=0,t[12]=0,t[13]=0,t[14]=0,t[15]=1,this}makeRotationFromQuaternion(e){return this.compose(Iv,e,Uv)}lookAt(e,t,i){let s=this.elements;return zt.subVectors(e,t),zt.lengthSq()===0&&(zt.z=1),zt.normalize(),Qn.crossVectors(i,zt),Qn.lengthSq()===0&&(Math.abs(i.z)===1?zt.x+=1e-4:zt.z+=1e-4,zt.normalize(),Qn.crossVectors(i,zt)),Qn.normalize(),vo.crossVectors(zt,Qn),s[0]=Qn.x,s[4]=vo.x,s[8]=zt.x,s[1]=Qn.y,s[5]=vo.y,s[9]=zt.y,s[2]=Qn.z,s[6]=vo.z,s[10]=zt.z,this}multiply(e){return this.multiplyMatrices(this,e)}premultiply(e){return this.multiplyMatrices(e,this)}multiplyMatrices(e,t){let i=e.elements,s=t.elements,r=this.elements,o=i[0],a=i[4],l=i[8],c=i[12],h=i[1],u=i[5],f=i[9],d=i[13],g=i[2],_=i[6],m=i[10],p=i[14],E=i[3],x=i[7],b=i[11],P=i[15],A=s[0],T=s[4],W=s[8],M=s[12],w=s[1],k=s[5],Z=s[9],ne=s[13],L=s[2],B=s[6],V=s[10],q=s[14],G=s[3],H=s[7],$=s[11],Q=s[15];return r[0]=o*A+a*w+l*L+c*G,r[4]=o*T+a*k+l*B+c*H,r[8]=o*W+a*Z+l*V+c*$,r[12]=o*M+a*ne+l*q+c*Q,r[1]=h*A+u*w+f*L+d*G,r[5]=h*T+u*k+f*B+d*H,r[9]=h*W+u*Z+f*V+d*$,r[13]=h*M+u*ne+f*q+d*Q,r[2]=g*A+_*w+m*L+p*G,r[6]=g*T+_*k+m*B+p*H,r[10]=g*W+_*Z+m*V+p*$,r[14]=g*M+_*ne+m*q+p*Q,r[3]=E*A+x*w+b*L+P*G,r[7]=E*T+x*k+b*B+P*H,r[11]=E*W+x*Z+b*V+P*$,r[15]=E*M+x*ne+b*q+P*Q,this}multiplyScalar(e){let t=this.elements;return t[0]*=e,t[4]*=e,t[8]*=e,t[12]*=e,t[1]*=e,t[5]*=e,t[9]*=e,t[13]*=e,t[2]*=e,t[6]*=e,t[10]*=e,t[14]*=e,t[3]*=e,t[7]*=e,t[11]*=e,t[15]*=e,this}determinant(){let e=this.elements,t=e[0],i=e[4],s=e[8],r=e[12],o=e[1],a=e[5],l=e[9],c=e[13],h=e[2],u=e[6],f=e[10],d=e[14],g=e[3],_=e[7],m=e[11],p=e[15];return g*(+r*l*u-s*c*u-r*a*f+i*c*f+s*a*d-i*l*d)+_*(+t*l*d-t*c*f+r*o*f-s*o*d+s*c*h-r*l*h)+m*(+t*c*u-t*a*d-r*o*u+i*o*d+r*a*h-i*c*h)+p*(-s*a*h-t*l*u+t*a*f+s*o*u-i*o*f+i*l*h)}transpose(){let e=this.elements,t;return t=e[1],e[1]=e[4],e[4]=t,t=e[2],e[2]=e[8],e[8]=t,t=e[6],e[6]=e[9],e[9]=t,t=e[3],e[3]=e[12],e[12]=t,t=e[7],e[7]=e[13],e[13]=t,t=e[11],e[11]=e[14],e[14]=t,this}setPosition(e,t,i){let s=this.elements;return e.isVector3?(s[12]=e.x,s[13]=e.y,s[14]=e.z):(s[12]=e,s[13]=t,s[14]=i),this}invert(){let e=this.elements,t=e[0],i=e[1],s=e[2],r=e[3],o=e[4],a=e[5],l=e[6],c=e[7],h=e[8],u=e[9],f=e[10],d=e[11],g=e[12],_=e[13],m=e[14],p=e[15],E=u*m*c-_*f*c+_*l*d-a*m*d-u*l*p+a*f*p,x=g*f*c-h*m*c-g*l*d+o*m*d+h*l*p-o*f*p,b=h*_*c-g*u*c+g*a*d-o*_*d-h*a*p+o*u*p,P=g*u*l-h*_*l-g*a*f+o*_*f+h*a*m-o*u*m,A=t*E+i*x+s*b+r*P;if(A===0)return this.set(0,0,0,0,0,0,0,0,0,0,0,0,0,0,0,0);let T=1/A;return e[0]=E*T,e[1]=(_*f*r-u*m*r-_*s*d+i*m*d+u*s*p-i*f*p)*T,e[2]=(a*m*r-_*l*r+_*s*c-i*m*c-a*s*p+i*l*p)*T,e[3]=(u*l*r-a*f*r-u*s*c+i*f*c+a*s*d-i*l*d)*T,e[4]=x*T,e[5]=(h*m*r-g*f*r+g*s*d-t*m*d-h*s*p+t*f*p)*T,e[6]=(g*l*r-o*m*r-g*s*c+t*m*c+o*s*p-t*l*p)*T,e[7]=(o*f*r-h*l*r+h*s*c-t*f*c-o*s*d+t*l*d)*T,e[8]=b*T,e[9]=(g*u*r-h*_*r-g*i*d+t*_*d+h*i*p-t*u*p)*T,e[10]=(o*_*r-g*a*r+g*i*c-t*_*c-o*i*p+t*a*p)*T,e[11]=(h*a*r-o*u*r-h*i*c+t*u*c+o*i*d-t*a*d)*T,e[12]=P*T,e[13]=(h*_*s-g*u*s+g*i*f-t*_*f-h*i*m+t*u*m)*T,e[14]=(g*a*s-o*_*s-g*i*l+t*_*l+o*i*m-t*a*m)*T,e[15]=(o*u*s-h*a*s+h*i*l-t*u*l-o*i*f+t*a*f)*T,this}scale(e){let t=this.elements,i=e.x,s=e.y,r=e.z;return t[0]*=i,t[4]*=s,t[8]*=r,t[1]*=i,t[5]*=s,t[9]*=r,t[2]*=i,t[6]*=s,t[10]*=r,t[3]*=i,t[7]*=s,t[11]*=r,this}getMaxScaleOnAxis(){let e=this.elements,t=e[0]*e[0]+e[1]*e[1]+e[2]*e[2],i=e[4]*e[4]+e[5]*e[5]+e[6]*e[6],s=e[8]*e[8]+e[9]*e[9]+e[10]*e[10];return Math.sqrt(Math.max(t,i,s))}makeTranslation(e,t,i){return e.isVector3?this.set(1,0,0,e.x,0,1,0,e.y,0,0,1,e.z,0,0,0,1):this.set(1,0,0,e,0,1,0,t,0,0,1,i,0,0,0,1),this}makeRotationX(e){let t=Math.cos(e),i=Math.sin(e);return this.set(1,0,0,0,0,t,-i,0,0,i,t,0,0,0,0,1),this}makeRotationY(e){let t=Math.cos(e),i=Math.sin(e);return this.set(t,0,i,0,0,1,0,0,-i,0,t,0,0,0,0,1),this}makeRotationZ(e){let t=Math.cos(e),i=Math.sin(e);return this.set(t,-i,0,0,i,t,0,0,0,0,1,0,0,0,0,1),this}makeRotationAxis(e,t){let i=Math.cos(t),s=Math.sin(t),r=1-i,o=e.x,a=e.y,l=e.z,c=r*o,h=r*a;return this.set(c*o+i,c*a-s*l,c*l+s*a,0,c*a+s*l,h*a+i,h*l-s*o,0,c*l-s*a,h*l+s*o,r*l*l+i,0,0,0,0,1),this}makeScale(e,t,i){return this.set(e,0,0,0,0,t,0,0,0,0,i,0,0,0,0,1),this}makeShear(e,t,i,s,r,o){return this.set(1,i,r,0,e,1,o,0,t,s,1,0,0,0,0,1),this}compose(e,t,i){let s=this.elements,r=t._x,o=t._y,a=t._z,l=t._w,c=r+r,h=o+o,u=a+a,f=r*c,d=r*h,g=r*u,_=o*h,m=o*u,p=a*u,E=l*c,x=l*h,b=l*u,P=i.x,A=i.y,T=i.z;return s[0]=(1-(_+p))*P,s[1]=(d+b)*P,s[2]=(g-x)*P,s[3]=0,s[4]=(d-b)*A,s[5]=(1-(f+p))*A,s[6]=(m+E)*A,s[7]=0,s[8]=(g+x)*T,s[9]=(m-E)*T,s[10]=(1-(f+_))*T,s[11]=0,s[12]=e.x,s[13]=e.y,s[14]=e.z,s[15]=1,this}decompose(e,t,i){let s=this.elements,r=us.set(s[0],s[1],s[2]).length(),o=us.set(s[4],s[5],s[6]).length(),a=us.set(s[8],s[9],s[10]).length();this.determinant()<0&&(r=-r),e.x=s[12],e.y=s[13],e.z=s[14],nn.copy(this);let c=1/r,h=1/o,u=1/a;return nn.elements[0]*=c,nn.elements[1]*=c,nn.elements[2]*=c,nn.elements[4]*=h,nn.elements[5]*=h,nn.elements[6]*=h,nn.elements[8]*=u,nn.elements[9]*=u,nn.elements[10]*=u,t.setFromRotationMatrix(nn),i.x=r,i.y=o,i.z=a,this}makePerspective(e,t,i,s,r,o,a=Nn){let l=this.elements,c=2*r/(t-e),h=2*r/(i-s),u=(t+e)/(t-e),f=(i+s)/(i-s),d,g;if(a===Nn)d=-(o+r)/(o-r),g=-2*o*r/(o-r);else if(a===Wo)d=-o/(o-r),g=-o*r/(o-r);else throw new Error("THREE.Matrix4.makePerspective(): Invalid coordinate system: "+a);return l[0]=c,l[4]=0,l[8]=u,l[12]=0,l[1]=0,l[5]=h,l[9]=f,l[13]=0,l[2]=0,l[6]=0,l[10]=d,l[14]=g,l[3]=0,l[7]=0,l[11]=-1,l[15]=0,this}makeOrthographic(e,t,i,s,r,o,a=Nn){let l=this.elements,c=1/(t-e),h=1/(i-s),u=1/(o-r),f=(t+e)*c,d=(i+s)*h,g,_;if(a===Nn)g=(o+r)*u,_=-2*u;else if(a===Wo)g=r*u,_=-1*u;else throw new Error("THREE.Matrix4.makeOrthographic(): Invalid coordinate system: "+a);return l[0]=2*c,l[4]=0,l[8]=0,l[12]=-f,l[1]=0,l[5]=2*h,l[9]=0,l[13]=-d,l[2]=0,l[6]=0,l[10]=_,l[14]=-g,l[3]=0,l[7]=0,l[11]=0,l[15]=1,this}equals(e){let t=this.elements,i=e.elements;for(let s=0;s<16;s++)if(t[s]!==i[s])return!1;return!0}fromArray(e,t=0){for(let i=0;i<16;i++)this.elements[i]=e[i+t];return this}toArray(e=[],t=0){let i=this.elements;return e[t]=i[0],e[t+1]=i[1],e[t+2]=i[2],e[t+3]=i[3],e[t+4]=i[4],e[t+5]=i[5],e[t+6]=i[6],e[t+7]=i[7],e[t+8]=i[8],e[t+9]=i[9],e[t+10]=i[10],e[t+11]=i[11],e[t+12]=i[12],e[t+13]=i[13],e[t+14]=i[14],e[t+15]=i[15],e}},us=new R,nn=new Et,Iv=new R(0,0,0),Uv=new R(1,1,1),Qn=new R,vo=new R,zt=new R,Dp=new Et,Op=new li,Is=class n{constructor(e=0,t=0,i=0,s=n.DEFAULT_ORDER){this.isEuler=!0,this._x=e,this._y=t,this._z=i,this._order=s}get x(){return this._x}set x(e){this._x=e,this._onChangeCallback()}get y(){return this._y}set y(e){this._y=e,this._onChangeCallback()}get z(){return this._z}set z(e){this._z=e,this._onChangeCallback()}get order(){return this._order}set order(e){this._order=e,this._onChangeCallback()}set(e,t,i,s=this._order){return this._x=e,this._y=t,this._z=i,this._order=s,this._onChangeCallback(),this}clone(){return new this.constructor(this._x,this._y,this._z,this._order)}copy(e){return this._x=e._x,this._y=e._y,this._z=e._z,this._order=e._order,this._onChangeCallback(),this}setFromRotationMatrix(e,t=this._order,i=!0){let s=e.elements,r=s[0],o=s[4],a=s[8],l=s[1],c=s[5],h=s[9],u=s[2],f=s[6],d=s[10];switch(t){case"XYZ":this._y=Math.asin(It(a,-1,1)),Math.abs(a)<.9999999?(this._x=Math.atan2(-h,d),this._z=Math.atan2(-o,r)):(this._x=Math.atan2(f,c),this._z=0);break;case"YXZ":this._x=Math.asin(-It(h,-1,1)),Math.abs(h)<.9999999?(this._y=Math.atan2(a,d),this._z=Math.atan2(l,c)):(this._y=Math.atan2(-u,r),this._z=0);break;case"ZXY":this._x=Math.asin(It(f,-1,1)),Math.abs(f)<.9999999?(this._y=Math.atan2(-u,d),this._z=Math.atan2(-o,c)):(this._y=0,this._z=Math.atan2(l,r));break;case"ZYX":this._y=Math.asin(-It(u,-1,1)),Math.abs(u)<.9999999?(this._x=Math.atan2(f,d),this._z=Math.atan2(l,r)):(this._x=0,this._z=Math.atan2(-o,c));break;case"YZX":this._z=Math.asin(It(l,-1,1)),Math.abs(l)<.9999999?(this._x=Math.atan2(-h,c),this._y=Math.atan2(-u,r)):(this._x=0,this._y=Math.atan2(a,d));break;case"XZY":this._z=Math.asin(-It(o,-1,1)),Math.abs(o)<.9999999?(this._x=Math.atan2(f,c),this._y=Math.atan2(a,r)):(this._x=Math.atan2(-h,d),this._y=0);break;default:console.warn("THREE.Euler: .setFromRotationMatrix() encountered an unknown order: "+t)}return this._order=t,i===!0&&this._onChangeCallback(),this}setFromQuaternion(e,t,i){return Dp.makeRotationFromQuaternion(e),this.setFromRotationMatrix(Dp,t,i)}setFromVector3(e,t=this._order){return this.set(e.x,e.y,e.z,t)}reorder(e){return Op.setFromEuler(this),this.setFromQuaternion(Op,e)}equals(e){return e._x===this._x&&e._y===this._y&&e._z===this._z&&e._order===this._order}fromArray(e){return this._x=e[0],this._y=e[1],this._z=e[2],e[3]!==void 0&&(this._order=e[3]),this._onChangeCallback(),this}toArray(e=[],t=0){return e[t]=this._x,e[t+1]=this._y,e[t+2]=this._z,e[t+3]=this._order,e}_onChange(e){return this._onChangeCallback=e,this}_onChangeCallback(){}*[Symbol.iterator](){yield this._x,yield this._y,yield this._z,yield this._order}};Is.DEFAULT_ORDER="XYZ";var Jo=class{constructor(){this.mask=1}set(e){this.mask=(1<<e|0)>>>0}enable(e){this.mask|=1<<e|0}enableAll(){this.mask=-1}toggle(e){this.mask^=1<<e|0}disable(e){this.mask&=~(1<<e|0)}disableAll(){this.mask=0}test(e){return(this.mask&e.mask)!==0}isEnabled(e){return(this.mask&(1<<e|0))!==0}},Nv=0,Bp=new R,fs=new li,Cn=new Et,Mo=new R,gr=new R,Dv=new R,Ov=new li,Fp=new R(1,0,0),kp=new R(0,1,0),zp=new R(0,0,1),Bv={type:"added"},Fv={type:"removed"},_n=class n extends ai{constructor(){super(),this.isObject3D=!0,Object.defineProperty(this,"id",{value:Nv++}),this.uuid=Tr(),this.name="",this.type="Object3D",this.parent=null,this.children=[],this.up=n.DEFAULT_UP.clone();let e=new R,t=new Is,i=new li,s=new R(1,1,1);function r(){i.setFromEuler(t,!1)}function o(){t.setFromQuaternion(i,void 0,!1)}t._onChange(r),i._onChange(o),Object.defineProperties(this,{position:{configurable:!0,enumerable:!0,value:e},rotation:{configurable:!0,enumerable:!0,value:t},quaternion:{configurable:!0,enumerable:!0,value:i},scale:{configurable:!0,enumerable:!0,value:s},modelViewMatrix:{value:new Et},normalMatrix:{value:new Fe}}),this.matrix=new Et,this.matrixWorld=new Et,this.matrixAutoUpdate=n.DEFAULT_MATRIX_AUTO_UPDATE,this.matrixWorldAutoUpdate=n.DEFAULT_MATRIX_WORLD_AUTO_UPDATE,this.matrixWorldNeedsUpdate=!1,this.layers=new Jo,this.visible=!0,this.castShadow=!1,this.receiveShadow=!1,this.frustumCulled=!0,this.renderOrder=0,this.animations=[],this.userData={}}onBeforeShadow(){}onAfterShadow(){}onBeforeRender(){}onAfterRender(){}applyMatrix4(e){this.matrixAutoUpdate&&this.updateMatrix(),this.matrix.premultiply(e),this.matrix.decompose(this.position,this.quaternion,this.scale)}applyQuaternion(e){return this.quaternion.premultiply(e),this}setRotationFromAxisAngle(e,t){this.quaternion.setFromAxisAngle(e,t)}setRotationFromEuler(e){this.quaternion.setFromEuler(e,!0)}setRotationFromMatrix(e){this.quaternion.setFromRotationMatrix(e)}setRotationFromQuaternion(e){this.quaternion.copy(e)}rotateOnAxis(e,t){return fs.setFromAxisAngle(e,t),this.quaternion.multiply(fs),this}rotateOnWorldAxis(e,t){return fs.setFromAxisAngle(e,t),this.quaternion.premultiply(fs),this}rotateX(e){return this.rotateOnAxis(Fp,e)}rotateY(e){return this.rotateOnAxis(kp,e)}rotateZ(e){return this.rotateOnAxis(zp,e)}translateOnAxis(e,t){return Bp.copy(e).applyQuaternion(this.quaternion),this.position.add(Bp.multiplyScalar(t)),this}translateX(e){return this.translateOnAxis(Fp,e)}translateY(e){return this.translateOnAxis(kp,e)}translateZ(e){return this.translateOnAxis(zp,e)}localToWorld(e){return this.updateWorldMatrix(!0,!1),e.applyMatrix4(this.matrixWorld)}worldToLocal(e){return this.updateWorldMatrix(!0,!1),e.applyMatrix4(Cn.copy(this.matrixWorld).invert())}lookAt(e,t,i){e.isVector3?Mo.copy(e):Mo.set(e,t,i);let s=this.parent;this.updateWorldMatrix(!0,!1),gr.setFromMatrixPosition(this.matrixWorld),this.isCamera||this.isLight?Cn.lookAt(gr,Mo,this.up):Cn.lookAt(Mo,gr,this.up),this.quaternion.setFromRotationMatrix(Cn),s&&(Cn.extractRotation(s.matrixWorld),fs.setFromRotationMatrix(Cn),this.quaternion.premultiply(fs.invert()))}add(e){if(arguments.length>1){for(let t=0;t<arguments.length;t++)this.add(arguments[t]);return this}return e===this?(console.error("THREE.Object3D.add: object can't be added as a child of itself.",e),this):(e&&e.isObject3D?(e.parent!==null&&e.parent.remove(e),e.parent=this,this.children.push(e),e.dispatchEvent(Bv)):console.error("THREE.Object3D.add: object not an instance of THREE.Object3D.",e),this)}remove(e){if(arguments.length>1){for(let i=0;i<arguments.length;i++)this.remove(arguments[i]);return this}let t=this.children.indexOf(e);return t!==-1&&(e.parent=null,this.children.splice(t,1),e.dispatchEvent(Fv)),this}removeFromParent(){let e=this.parent;return e!==null&&e.remove(this),this}clear(){return this.remove(...this.children)}attach(e){return this.updateWorldMatrix(!0,!1),Cn.copy(this.matrixWorld).invert(),e.parent!==null&&(e.parent.updateWorldMatrix(!0,!1),Cn.multiply(e.parent.matrixWorld)),e.applyMatrix4(Cn),this.add(e),e.updateWorldMatrix(!1,!0),this}getObjectById(e){return this.getObjectByProperty("id",e)}getObjectByName(e){return this.getObjectByProperty("name",e)}getObjectByProperty(e,t){if(this[e]===t)return this;for(let i=0,s=this.children.length;i<s;i++){let o=this.children[i].getObjectByProperty(e,t);if(o!==void 0)return o}}getObjectsByProperty(e,t,i=[]){this[e]===t&&i.push(this);let s=this.children;for(let r=0,o=s.length;r<o;r++)s[r].getObjectsByProperty(e,t,i);return i}getWorldPosition(e){return this.updateWorldMatrix(!0,!1),e.setFromMatrixPosition(this.matrixWorld)}getWorldQuaternion(e){return this.updateWorldMatrix(!0,!1),this.matrixWorld.decompose(gr,e,Dv),e}getWorldScale(e){return this.updateWorldMatrix(!0,!1),this.matrixWorld.decompose(gr,Ov,e),e}getWorldDirection(e){this.updateWorldMatrix(!0,!1);let t=this.matrixWorld.elements;return e.set(t[8],t[9],t[10]).normalize()}raycast(){}traverse(e){e(this);let t=this.children;for(let i=0,s=t.length;i<s;i++)t[i].traverse(e)}traverseVisible(e){if(this.visible===!1)return;e(this);let t=this.children;for(let i=0,s=t.length;i<s;i++)t[i].traverseVisible(e)}traverseAncestors(e){let t=this.parent;t!==null&&(e(t),t.traverseAncestors(e))}updateMatrix(){this.matrix.compose(this.position,this.quaternion,this.scale),this.matrixWorldNeedsUpdate=!0}updateMatrixWorld(e){this.matrixAutoUpdate&&this.updateMatrix(),(this.matrixWorldNeedsUpdate||e)&&(this.parent===null?this.matrixWorld.copy(this.matrix):this.matrixWorld.multiplyMatrices(this.parent.matrixWorld,this.matrix),this.matrixWorldNeedsUpdate=!1,e=!0);let t=this.children;for(let i=0,s=t.length;i<s;i++){let r=t[i];(r.matrixWorldAutoUpdate===!0||e===!0)&&r.updateMatrixWorld(e)}}updateWorldMatrix(e,t){let i=this.parent;if(e===!0&&i!==null&&i.matrixWorldAutoUpdate===!0&&i.updateWorldMatrix(!0,!1),this.matrixAutoUpdate&&this.updateMatrix(),this.parent===null?this.matrixWorld.copy(this.matrix):this.matrixWorld.multiplyMatrices(this.parent.matrixWorld,this.matrix),t===!0){let s=this.children;for(let r=0,o=s.length;r<o;r++){let a=s[r];a.matrixWorldAutoUpdate===!0&&a.updateWorldMatrix(!1,!0)}}}toJSON(e){let t=e===void 0||typeof e=="string",i={};t&&(e={geometries:{},materials:{},textures:{},images:{},shapes:{},skeletons:{},animations:{},nodes:{}},i.metadata={version:4.6,type:"Object",generator:"Object3D.toJSON"});let s={};s.uuid=this.uuid,s.type=this.type,this.name!==""&&(s.name=this.name),this.castShadow===!0&&(s.castShadow=!0),this.receiveShadow===!0&&(s.receiveShadow=!0),this.visible===!1&&(s.visible=!1),this.frustumCulled===!1&&(s.frustumCulled=!1),this.renderOrder!==0&&(s.renderOrder=this.renderOrder),Object.keys(this.userData).length>0&&(s.userData=this.userData),s.layers=this.layers.mask,s.matrix=this.matrix.toArray(),s.up=this.up.toArray(),this.matrixAutoUpdate===!1&&(s.matrixAutoUpdate=!1),this.isInstancedMesh&&(s.type="InstancedMesh",s.count=this.count,s.instanceMatrix=this.instanceMatrix.toJSON(),this.instanceColor!==null&&(s.instanceColor=this.instanceColor.toJSON())),this.isBatchedMesh&&(s.type="BatchedMesh",s.perObjectFrustumCulled=this.perObjectFrustumCulled,s.sortObjects=this.sortObjects,s.drawRanges=this._drawRanges,s.reservedRanges=this._reservedRanges,s.visibility=this._visibility,s.active=this._active,s.bounds=this._bounds.map(a=>({boxInitialized:a.boxInitialized,boxMin:a.box.min.toArray(),boxMax:a.box.max.toArray(),sphereInitialized:a.sphereInitialized,sphereRadius:a.sphere.radius,sphereCenter:a.sphere.center.toArray()})),s.maxGeometryCount=this._maxGeometryCount,s.maxVertexCount=this._maxVertexCount,s.maxIndexCount=this._maxIndexCount,s.geometryInitialized=this._geometryInitialized,s.geometryCount=this._geometryCount,s.matricesTexture=this._matricesTexture.toJSON(e),this.boundingSphere!==null&&(s.boundingSphere={center:s.boundingSphere.center.toArray(),radius:s.boundingSphere.radius}),this.boundingBox!==null&&(s.boundingBox={min:s.boundingBox.min.toArray(),max:s.boundingBox.max.toArray()}));function r(a,l){return a[l.uuid]===void 0&&(a[l.uuid]=l.toJSON(e)),l.uuid}if(this.isScene)this.background&&(this.background.isColor?s.background=this.background.toJSON():this.background.isTexture&&(s.background=this.background.toJSON(e).uuid)),this.environment&&this.environment.isTexture&&this.environment.isRenderTargetTexture!==!0&&(s.environment=this.environment.toJSON(e).uuid);else if(this.isMesh||this.isLine||this.isPoints){s.geometry=r(e.geometries,this.geometry);let a=this.geometry.parameters;if(a!==void 0&&a.shapes!==void 0){let l=a.shapes;if(Array.isArray(l))for(let c=0,h=l.length;c<h;c++){let u=l[c];r(e.shapes,u)}else r(e.shapes,l)}}if(this.isSkinnedMesh&&(s.bindMode=this.bindMode,s.bindMatrix=this.bindMatrix.toArray(),this.skeleton!==void 0&&(r(e.skeletons,this.skeleton),s.skeleton=this.skeleton.uuid)),this.material!==void 0)if(Array.isArray(this.material)){let a=[];for(let l=0,c=this.material.length;l<c;l++)a.push(r(e.materials,this.material[l]));s.material=a}else s.material=r(e.materials,this.material);if(this.children.length>0){s.children=[];for(let a=0;a<this.children.length;a++)s.children.push(this.children[a].toJSON(e).object)}if(this.animations.length>0){s.animations=[];for(let a=0;a<this.animations.length;a++){let l=this.animations[a];s.animations.push(r(e.animations,l))}}if(t){let a=o(e.geometries),l=o(e.materials),c=o(e.textures),h=o(e.images),u=o(e.shapes),f=o(e.skeletons),d=o(e.animations),g=o(e.nodes);a.length>0&&(i.geometries=a),l.length>0&&(i.materials=l),c.length>0&&(i.textures=c),h.length>0&&(i.images=h),u.length>0&&(i.shapes=u),f.length>0&&(i.skeletons=f),d.length>0&&(i.animations=d),g.length>0&&(i.nodes=g)}return i.object=s,i;function o(a){let l=[];for(let c in a){let h=a[c];delete h.metadata,l.push(h)}return l}}clone(e){return new this.constructor().copy(this,e)}copy(e,t=!0){if(this.name=e.name,this.up.copy(e.up),this.position.copy(e.position),this.rotation.order=e.rotation.order,this.quaternion.copy(e.quaternion),this.scale.copy(e.scale),this.matrix.copy(e.matrix),this.matrixWorld.copy(e.matrixWorld),this.matrixAutoUpdate=e.matrixAutoUpdate,this.matrixWorldAutoUpdate=e.matrixWorldAutoUpdate,this.matrixWorldNeedsUpdate=e.matrixWorldNeedsUpdate,this.layers.mask=e.layers.mask,this.visible=e.visible,this.castShadow=e.castShadow,this.receiveShadow=e.receiveShadow,this.frustumCulled=e.frustumCulled,this.renderOrder=e.renderOrder,this.animations=e.animations.slice(),this.userData=JSON.parse(JSON.stringify(e.userData)),t===!0)for(let i=0;i<e.children.length;i++){let s=e.children[i];this.add(s.clone())}return this}};_n.DEFAULT_UP=new R(0,1,0);_n.DEFAULT_MATRIX_AUTO_UPDATE=!0;_n.DEFAULT_MATRIX_WORLD_AUTO_UPDATE=!0;var sn=new R,Rn=new R,nc=new R,Pn=new R,ds=new R,ps=new R,Vp=new R,ic=new R,sc=new R,rc=new R,So=!1,Ss=class n{constructor(e=new R,t=new R,i=new R){this.a=e,this.b=t,this.c=i}static getNormal(e,t,i,s){s.subVectors(i,t),sn.subVectors(e,t),s.cross(sn);let r=s.lengthSq();return r>0?s.multiplyScalar(1/Math.sqrt(r)):s.set(0,0,0)}static getBarycoord(e,t,i,s,r){sn.subVectors(s,t),Rn.subVectors(i,t),nc.subVectors(e,t);let o=sn.dot(sn),a=sn.dot(Rn),l=sn.dot(nc),c=Rn.dot(Rn),h=Rn.dot(nc),u=o*c-a*a;if(u===0)return r.set(0,0,0),null;let f=1/u,d=(c*l-a*h)*f,g=(o*h-a*l)*f;return r.set(1-d-g,g,d)}static containsPoint(e,t,i,s){return this.getBarycoord(e,t,i,s,Pn)===null?!1:Pn.x>=0&&Pn.y>=0&&Pn.x+Pn.y<=1}static getUV(e,t,i,s,r,o,a,l){return So===!1&&(console.warn("THREE.Triangle.getUV() has been renamed to THREE.Triangle.getInterpolation()."),So=!0),this.getInterpolation(e,t,i,s,r,o,a,l)}static getInterpolation(e,t,i,s,r,o,a,l){return this.getBarycoord(e,t,i,s,Pn)===null?(l.x=0,l.y=0,"z"in l&&(l.z=0),"w"in l&&(l.w=0),null):(l.setScalar(0),l.addScaledVector(r,Pn.x),l.addScaledVector(o,Pn.y),l.addScaledVector(a,Pn.z),l)}static isFrontFacing(e,t,i,s){return sn.subVectors(i,t),Rn.subVectors(e,t),sn.cross(Rn).dot(s)<0}set(e,t,i){return this.a.copy(e),this.b.copy(t),this.c.copy(i),this}setFromPointsAndIndices(e,t,i,s){return this.a.copy(e[t]),this.b.copy(e[i]),this.c.copy(e[s]),this}setFromAttributeAndIndices(e,t,i,s){return this.a.fromBufferAttribute(e,t),this.b.fromBufferAttribute(e,i),this.c.fromBufferAttribute(e,s),this}clone(){return new this.constructor().copy(this)}copy(e){return this.a.copy(e.a),this.b.copy(e.b),this.c.copy(e.c),this}getArea(){return sn.subVectors(this.c,this.b),Rn.subVectors(this.a,this.b),sn.cross(Rn).length()*.5}getMidpoint(e){return e.addVectors(this.a,this.b).add(this.c).multiplyScalar(1/3)}getNormal(e){return n.getNormal(this.a,this.b,this.c,e)}getPlane(e){return e.setFromCoplanarPoints(this.a,this.b,this.c)}getBarycoord(e,t){return n.getBarycoord(e,this.a,this.b,this.c,t)}getUV(e,t,i,s,r){return So===!1&&(console.warn("THREE.Triangle.getUV() has been renamed to THREE.Triangle.getInterpolation()."),So=!0),n.getInterpolation(e,this.a,this.b,this.c,t,i,s,r)}getInterpolation(e,t,i,s,r){return n.getInterpolation(e,this.a,this.b,this.c,t,i,s,r)}containsPoint(e){return n.containsPoint(e,this.a,this.b,this.c)}isFrontFacing(e){return n.isFrontFacing(this.a,this.b,this.c,e)}intersectsBox(e){return e.intersectsTriangle(this)}closestPointToPoint(e,t){let i=this.a,s=this.b,r=this.c,o,a;ds.subVectors(s,i),ps.subVectors(r,i),ic.subVectors(e,i);let l=ds.dot(ic),c=ps.dot(ic);if(l<=0&&c<=0)return t.copy(i);sc.subVectors(e,s);let h=ds.dot(sc),u=ps.dot(sc);if(h>=0&&u<=h)return t.copy(s);let f=l*u-h*c;if(f<=0&&l>=0&&h<=0)return o=l/(l-h),t.copy(i).addScaledVector(ds,o);rc.subVectors(e,r);let d=ds.dot(rc),g=ps.dot(rc);if(g>=0&&d<=g)return t.copy(r);let _=d*c-l*g;if(_<=0&&c>=0&&g<=0)return a=c/(c-g),t.copy(i).addScaledVector(ps,a);let m=h*g-d*u;if(m<=0&&u-h>=0&&d-g>=0)return Vp.subVectors(r,s),a=(u-h)/(u-h+(d-g)),t.copy(s).addScaledVector(Vp,a);let p=1/(m+_+f);return o=_*p,a=f*p,t.copy(i).addScaledVector(ds,o).addScaledVector(ps,a)}equals(e){return e.a.equals(this.a)&&e.b.equals(this.b)&&e.c.equals(this.c)}},Cm={aliceblue:15792383,antiquewhite:16444375,aqua:65535,aquamarine:8388564,azure:15794175,beige:16119260,bisque:16770244,black:0,blanchedalmond:16772045,blue:255,blueviolet:9055202,brown:10824234,burlywood:14596231,cadetblue:6266528,chartreuse:8388352,chocolate:13789470,coral:16744272,cornflowerblue:6591981,cornsilk:16775388,crimson:14423100,cyan:65535,darkblue:139,darkcyan:35723,darkgoldenrod:12092939,darkgray:11119017,darkgreen:25600,darkgrey:11119017,darkkhaki:12433259,darkmagenta:9109643,darkolivegreen:5597999,darkorange:16747520,darkorchid:10040012,darkred:9109504,darksalmon:15308410,darkseagreen:9419919,darkslateblue:4734347,darkslategray:3100495,darkslategrey:3100495,darkturquoise:52945,darkviolet:9699539,deeppink:16716947,deepskyblue:49151,dimgray:6908265,dimgrey:6908265,dodgerblue:2003199,firebrick:11674146,floralwhite:16775920,forestgreen:2263842,fuchsia:16711935,gainsboro:14474460,ghostwhite:16316671,gold:16766720,goldenrod:14329120,gray:8421504,green:32768,greenyellow:11403055,grey:8421504,honeydew:15794160,hotpink:16738740,indianred:13458524,indigo:4915330,ivory:16777200,khaki:15787660,lavender:15132410,lavenderblush:16773365,lawngreen:8190976,lemonchiffon:16775885,lightblue:11393254,lightcoral:15761536,lightcyan:14745599,lightgoldenrodyellow:16448210,lightgray:13882323,lightgreen:9498256,lightgrey:13882323,lightpink:16758465,lightsalmon:16752762,lightseagreen:2142890,lightskyblue:8900346,lightslategray:7833753,lightslategrey:7833753,lightsteelblue:11584734,lightyellow:16777184,lime:65280,limegreen:3329330,linen:16445670,magenta:16711935,maroon:8388608,mediumaquamarine:6737322,mediumblue:205,mediumorchid:12211667,mediumpurple:9662683,mediumseagreen:3978097,mediumslateblue:8087790,mediumspringgreen:64154,mediumturquoise:4772300,mediumvioletred:13047173,midnightblue:1644912,mintcream:16121850,mistyrose:16770273,moccasin:16770229,navajowhite:16768685,navy:128,oldlace:16643558,olive:8421376,olivedrab:7048739,orange:16753920,orangered:16729344,orchid:14315734,palegoldenrod:15657130,palegreen:10025880,paleturquoise:11529966,palevioletred:14381203,papayawhip:16773077,peachpuff:16767673,peru:13468991,pink:16761035,plum:14524637,powderblue:11591910,purple:8388736,rebeccapurple:6697881,red:16711680,rosybrown:12357519,royalblue:4286945,saddlebrown:9127187,salmon:16416882,sandybrown:16032864,seagreen:3050327,seashell:16774638,sienna:10506797,silver:12632256,skyblue:8900331,slateblue:6970061,slategray:7372944,slategrey:7372944,snow:16775930,springgreen:65407,steelblue:4620980,tan:13808780,teal:32896,thistle:14204888,tomato:16737095,turquoise:4251856,violet:15631086,wheat:16113331,white:16777215,whitesmoke:16119285,yellow:16776960,yellowgreen:10145074},ei={h:0,s:0,l:0},wo={h:0,s:0,l:0};function oc(n,e,t){return t<0&&(t+=1),t>1&&(t-=1),t<1/6?n+(e-n)*6*t:t<1/2?e:t<2/3?n+(e-n)*6*(2/3-t):n}var We=class{constructor(e,t,i){return this.isColor=!0,this.r=1,this.g=1,this.b=1,this.set(e,t,i)}set(e,t,i){if(t===void 0&&i===void 0){let s=e;s&&s.isColor?this.copy(s):typeof s=="number"?this.setHex(s):typeof s=="string"&&this.setStyle(s)}else this.setRGB(e,t,i);return this}setScalar(e){return this.r=e,this.g=e,this.b=e,this}setHex(e,t=yt){return e=Math.floor(e),this.r=(e>>16&255)/255,this.g=(e>>8&255)/255,this.b=(e&255)/255,Ye.toWorkingColorSpace(this,t),this}setRGB(e,t,i,s=Ye.workingColorSpace){return this.r=e,this.g=t,this.b=i,Ye.toWorkingColorSpace(this,s),this}setHSL(e,t,i,s=Ye.workingColorSpace){if(e=Tv(e,1),t=It(t,0,1),i=It(i,0,1),t===0)this.r=this.g=this.b=i;else{let r=i<=.5?i*(1+t):i+t-i*t,o=2*i-r;this.r=oc(o,r,e+1/3),this.g=oc(o,r,e),this.b=oc(o,r,e-1/3)}return Ye.toWorkingColorSpace(this,s),this}setStyle(e,t=yt){function i(r){r!==void 0&&parseFloat(r)<1&&console.warn("THREE.Color: Alpha component of "+e+" will be ignored.")}let s;if(s=/^(\w+)\(([^\)]*)\)/.exec(e)){let r,o=s[1],a=s[2];switch(o){case"rgb":case"rgba":if(r=/^\s*(\d+)\s*,\s*(\d+)\s*,\s*(\d+)\s*(?:,\s*(\d*\.?\d+)\s*)?$/.exec(a))return i(r[4]),this.setRGB(Math.min(255,parseInt(r[1],10))/255,Math.min(255,parseInt(r[2],10))/255,Math.min(255,parseInt(r[3],10))/255,t);if(r=/^\s*(\d+)\%\s*,\s*(\d+)\%\s*,\s*(\d+)\%\s*(?:,\s*(\d*\.?\d+)\s*)?$/.exec(a))return i(r[4]),this.setRGB(Math.min(100,parseInt(r[1],10))/100,Math.min(100,parseInt(r[2],10))/100,Math.min(100,parseInt(r[3],10))/100,t);break;case"hsl":case"hsla":if(r=/^\s*(\d*\.?\d+)\s*,\s*(\d*\.?\d+)\%\s*,\s*(\d*\.?\d+)\%\s*(?:,\s*(\d*\.?\d+)\s*)?$/.exec(a))return i(r[4]),this.setHSL(parseFloat(r[1])/360,parseFloat(r[2])/100,parseFloat(r[3])/100,t);break;default:console.warn("THREE.Color: Unknown color model "+e)}}else if(s=/^\#([A-Fa-f\d]+)$/.exec(e)){let r=s[1],o=r.length;if(o===3)return this.setRGB(parseInt(r.charAt(0),16)/15,parseInt(r.charAt(1),16)/15,parseInt(r.charAt(2),16)/15,t);if(o===6)return this.setHex(parseInt(r,16),t);console.warn("THREE.Color: Invalid hex color "+e)}else if(e&&e.length>0)return this.setColorName(e,t);return this}setColorName(e,t=yt){let i=Cm[e.toLowerCase()];return i!==void 0?this.setHex(i,t):console.warn("THREE.Color: Unknown color "+e),this}clone(){return new this.constructor(this.r,this.g,this.b)}copy(e){return this.r=e.r,this.g=e.g,this.b=e.b,this}copySRGBToLinear(e){return this.r=As(e.r),this.g=As(e.g),this.b=As(e.b),this}copyLinearToSRGB(e){return this.r=Zl(e.r),this.g=Zl(e.g),this.b=Zl(e.b),this}convertSRGBToLinear(){return this.copySRGBToLinear(this),this}convertLinearToSRGB(){return this.copyLinearToSRGB(this),this}getHex(e=yt){return Ye.fromWorkingColorSpace(wt.copy(this),e),Math.round(It(wt.r*255,0,255))*65536+Math.round(It(wt.g*255,0,255))*256+Math.round(It(wt.b*255,0,255))}getHexString(e=yt){return("000000"+this.getHex(e).toString(16)).slice(-6)}getHSL(e,t=Ye.workingColorSpace){Ye.fromWorkingColorSpace(wt.copy(this),t);let i=wt.r,s=wt.g,r=wt.b,o=Math.max(i,s,r),a=Math.min(i,s,r),l,c,h=(a+o)/2;if(a===o)l=0,c=0;else{let u=o-a;switch(c=h<=.5?u/(o+a):u/(2-o-a),o){case i:l=(s-r)/u+(s<r?6:0);break;case s:l=(r-i)/u+2;break;case r:l=(i-s)/u+4;break}l/=6}return e.h=l,e.s=c,e.l=h,e}getRGB(e,t=Ye.workingColorSpace){return Ye.fromWorkingColorSpace(wt.copy(this),t),e.r=wt.r,e.g=wt.g,e.b=wt.b,e}getStyle(e=yt){Ye.fromWorkingColorSpace(wt.copy(this),e);let t=wt.r,i=wt.g,s=wt.b;return e!==yt?`color(${e} ${t.toFixed(3)} ${i.toFixed(3)} ${s.toFixed(3)})`:`rgb(${Math.round(t*255)},${Math.round(i*255)},${Math.round(s*255)})`}offsetHSL(e,t,i){return this.getHSL(ei),this.setHSL(ei.h+e,ei.s+t,ei.l+i)}add(e){return this.r+=e.r,this.g+=e.g,this.b+=e.b,this}addColors(e,t){return this.r=e.r+t.r,this.g=e.g+t.g,this.b=e.b+t.b,this}addScalar(e){return this.r+=e,this.g+=e,this.b+=e,this}sub(e){return this.r=Math.max(0,this.r-e.r),this.g=Math.max(0,this.g-e.g),this.b=Math.max(0,this.b-e.b),this}multiply(e){return this.r*=e.r,this.g*=e.g,this.b*=e.b,this}multiplyScalar(e){return this.r*=e,this.g*=e,this.b*=e,this}lerp(e,t){return this.r+=(e.r-this.r)*t,this.g+=(e.g-this.g)*t,this.b+=(e.b-this.b)*t,this}lerpColors(e,t,i){return this.r=e.r+(t.r-e.r)*i,this.g=e.g+(t.g-e.g)*i,this.b=e.b+(t.b-e.b)*i,this}lerpHSL(e,t){this.getHSL(ei),e.getHSL(wo);let i=Xl(ei.h,wo.h,t),s=Xl(ei.s,wo.s,t),r=Xl(ei.l,wo.l,t);return this.setHSL(i,s,r),this}setFromVector3(e){return this.r=e.x,this.g=e.y,this.b=e.z,this}applyMatrix3(e){let t=this.r,i=this.g,s=this.b,r=e.elements;return this.r=r[0]*t+r[3]*i+r[6]*s,this.g=r[1]*t+r[4]*i+r[7]*s,this.b=r[2]*t+r[5]*i+r[8]*s,this}equals(e){return e.r===this.r&&e.g===this.g&&e.b===this.b}fromArray(e,t=0){return this.r=e[t],this.g=e[t+1],this.b=e[t+2],this}toArray(e=[],t=0){return e[t]=this.r,e[t+1]=this.g,e[t+2]=this.b,e}fromBufferAttribute(e,t){return this.r=e.getX(t),this.g=e.getY(t),this.b=e.getZ(t),this}toJSON(){return this.getHex()}*[Symbol.iterator](){yield this.r,yield this.g,yield this.b}},wt=new We;We.NAMES=Cm;var kv=0,Us=class extends ai{constructor(){super(),this.isMaterial=!0,Object.defineProperty(this,"id",{value:kv++}),this.uuid=Tr(),this.name="",this.type="Material",this.blending=Ts,this.side=oi,this.vertexColors=!1,this.opacity=1,this.transparent=!1,this.alphaHash=!1,this.blendSrc=mc,this.blendDst=gc,this.blendEquation=Pi,this.blendSrcAlpha=null,this.blendDstAlpha=null,this.blendEquationAlpha=null,this.blendColor=new We(0,0,0),this.blendAlpha=0,this.depthFunc=Fo,this.depthTest=!0,this.depthWrite=!0,this.stencilWriteMask=255,this.stencilFunc=Ap,this.stencilRef=0,this.stencilFuncMask=255,this.stencilFail=os,this.stencilZFail=os,this.stencilZPass=os,this.stencilWrite=!1,this.clippingPlanes=null,this.clipIntersection=!1,this.clipShadows=!1,this.shadowSide=null,this.colorWrite=!0,this.precision=null,this.polygonOffset=!1,this.polygonOffsetFactor=0,this.polygonOffsetUnits=0,this.dithering=!1,this.alphaToCoverage=!1,this.premultipliedAlpha=!1,this.forceSinglePass=!1,this.visible=!0,this.toneMapped=!0,this.userData={},this.version=0,this._alphaTest=0}get alphaTest(){return this._alphaTest}set alphaTest(e){this._alphaTest>0!=e>0&&this.version++,this._alphaTest=e}onBuild(){}onBeforeRender(){}onBeforeCompile(){}customProgramCacheKey(){return this.onBeforeCompile.toString()}setValues(e){if(e!==void 0)for(let t in e){let i=e[t];if(i===void 0){console.warn(`THREE.Material: parameter '${t}' has value of undefined.`);continue}let s=this[t];if(s===void 0){console.warn(`THREE.Material: '${t}' is not a property of THREE.${this.type}.`);continue}s&&s.isColor?s.set(i):s&&s.isVector3&&i&&i.isVector3?s.copy(i):this[t]=i}}toJSON(e){let t=e===void 0||typeof e=="string";t&&(e={textures:{},images:{}});let i={metadata:{version:4.6,type:"Material",generator:"Material.toJSON"}};i.uuid=this.uuid,i.type=this.type,this.name!==""&&(i.name=this.name),this.color&&this.color.isColor&&(i.color=this.color.getHex()),this.roughness!==void 0&&(i.roughness=this.roughness),this.metalness!==void 0&&(i.metalness=this.metalness),this.sheen!==void 0&&(i.sheen=this.sheen),this.sheenColor&&this.sheenColor.isColor&&(i.sheenColor=this.sheenColor.getHex()),this.sheenRoughness!==void 0&&(i.sheenRoughness=this.sheenRoughness),this.emissive&&this.emissive.isColor&&(i.emissive=this.emissive.getHex()),this.emissiveIntensity&&this.emissiveIntensity!==1&&(i.emissiveIntensity=this.emissiveIntensity),this.specular&&this.specular.isColor&&(i.specular=this.specular.getHex()),this.specularIntensity!==void 0&&(i.specularIntensity=this.specularIntensity),this.specularColor&&this.specularColor.isColor&&(i.specularColor=this.specularColor.getHex()),this.shininess!==void 0&&(i.shininess=this.shininess),this.clearcoat!==void 0&&(i.clearcoat=this.clearcoat),this.clearcoatRoughness!==void 0&&(i.clearcoatRoughness=this.clearcoatRoughness),this.clearcoatMap&&this.clearcoatMap.isTexture&&(i.clearcoatMap=this.clearcoatMap.toJSON(e).uuid),this.clearcoatRoughnessMap&&this.clearcoatRoughnessMap.isTexture&&(i.clearcoatRoughnessMap=this.clearcoatRoughnessMap.toJSON(e).uuid),this.clearcoatNormalMap&&this.clearcoatNormalMap.isTexture&&(i.clearcoatNormalMap=this.clearcoatNormalMap.toJSON(e).uuid,i.clearcoatNormalScale=this.clearcoatNormalScale.toArray()),this.iridescence!==void 0&&(i.iridescence=this.iridescence),this.iridescenceIOR!==void 0&&(i.iridescenceIOR=this.iridescenceIOR),this.iridescenceThicknessRange!==void 0&&(i.iridescenceThicknessRange=this.iridescenceThicknessRange),this.iridescenceMap&&this.iridescenceMap.isTexture&&(i.iridescenceMap=this.iridescenceMap.toJSON(e).uuid),this.iridescenceThicknessMap&&this.iridescenceThicknessMap.isTexture&&(i.iridescenceThicknessMap=this.iridescenceThicknessMap.toJSON(e).uuid),this.anisotropy!==void 0&&(i.anisotropy=this.anisotropy),this.anisotropyRotation!==void 0&&(i.anisotropyRotation=this.anisotropyRotation),this.anisotropyMap&&this.anisotropyMap.isTexture&&(i.anisotropyMap=this.anisotropyMap.toJSON(e).uuid),this.map&&this.map.isTexture&&(i.map=this.map.toJSON(e).uuid),this.matcap&&this.matcap.isTexture&&(i.matcap=this.matcap.toJSON(e).uuid),this.alphaMap&&this.alphaMap.isTexture&&(i.alphaMap=this.alphaMap.toJSON(e).uuid),this.lightMap&&this.lightMap.isTexture&&(i.lightMap=this.lightMap.toJSON(e).uuid,i.lightMapIntensity=this.lightMapIntensity),this.aoMap&&this.aoMap.isTexture&&(i.aoMap=this.aoMap.toJSON(e).uuid,i.aoMapIntensity=this.aoMapIntensity),this.bumpMap&&this.bumpMap.isTexture&&(i.bumpMap=this.bumpMap.toJSON(e).uuid,i.bumpScale=this.bumpScale),this.normalMap&&this.normalMap.isTexture&&(i.normalMap=this.normalMap.toJSON(e).uuid,i.normalMapType=this.normalMapType,i.normalScale=this.normalScale.toArray()),this.displacementMap&&this.displacementMap.isTexture&&(i.displacementMap=this.displacementMap.toJSON(e).uuid,i.displacementScale=this.displacementScale,i.displacementBias=this.displacementBias),this.roughnessMap&&this.roughnessMap.isTexture&&(i.roughnessMap=this.roughnessMap.toJSON(e).uuid),this.metalnessMap&&this.metalnessMap.isTexture&&(i.metalnessMap=this.metalnessMap.toJSON(e).uuid),this.emissiveMap&&this.emissiveMap.isTexture&&(i.emissiveMap=this.emissiveMap.toJSON(e).uuid),this.specularMap&&this.specularMap.isTexture&&(i.specularMap=this.specularMap.toJSON(e).uuid),this.specularIntensityMap&&this.specularIntensityMap.isTexture&&(i.specularIntensityMap=this.specularIntensityMap.toJSON(e).uuid),this.specularColorMap&&this.specularColorMap.isTexture&&(i.specularColorMap=this.specularColorMap.toJSON(e).uuid),this.envMap&&this.envMap.isTexture&&(i.envMap=this.envMap.toJSON(e).uuid,this.combine!==void 0&&(i.combine=this.combine)),this.envMapIntensity!==void 0&&(i.envMapIntensity=this.envMapIntensity),this.reflectivity!==void 0&&(i.reflectivity=this.reflectivity),this.refractionRatio!==void 0&&(i.refractionRatio=this.refractionRatio),this.gradientMap&&this.gradientMap.isTexture&&(i.gradientMap=this.gradientMap.toJSON(e).uuid),this.transmission!==void 0&&(i.transmission=this.transmission),this.transmissionMap&&this.transmissionMap.isTexture&&(i.transmissionMap=this.transmissionMap.toJSON(e).uuid),this.thickness!==void 0&&(i.thickness=this.thickness),this.thicknessMap&&this.thicknessMap.isTexture&&(i.thicknessMap=this.thicknessMap.toJSON(e).uuid),this.attenuationDistance!==void 0&&this.attenuationDistance!==1/0&&(i.attenuationDistance=this.attenuationDistance),this.attenuationColor!==void 0&&(i.attenuationColor=this.attenuationColor.getHex()),this.size!==void 0&&(i.size=this.size),this.shadowSide!==null&&(i.shadowSide=this.shadowSide),this.sizeAttenuation!==void 0&&(i.sizeAttenuation=this.sizeAttenuation),this.blending!==Ts&&(i.blending=this.blending),this.side!==oi&&(i.side=this.side),this.vertexColors===!0&&(i.vertexColors=!0),this.opacity<1&&(i.opacity=this.opacity),this.transparent===!0&&(i.transparent=!0),this.blendSrc!==mc&&(i.blendSrc=this.blendSrc),this.blendDst!==gc&&(i.blendDst=this.blendDst),this.blendEquation!==Pi&&(i.blendEquation=this.blendEquation),this.blendSrcAlpha!==null&&(i.blendSrcAlpha=this.blendSrcAlpha),this.blendDstAlpha!==null&&(i.blendDstAlpha=this.blendDstAlpha),this.blendEquationAlpha!==null&&(i.blendEquationAlpha=this.blendEquationAlpha),this.blendColor&&this.blendColor.isColor&&(i.blendColor=this.blendColor.getHex()),this.blendAlpha!==0&&(i.blendAlpha=this.blendAlpha),this.depthFunc!==Fo&&(i.depthFunc=this.depthFunc),this.depthTest===!1&&(i.depthTest=this.depthTest),this.depthWrite===!1&&(i.depthWrite=this.depthWrite),this.colorWrite===!1&&(i.colorWrite=this.colorWrite),this.stencilWriteMask!==255&&(i.stencilWriteMask=this.stencilWriteMask),this.stencilFunc!==Ap&&(i.stencilFunc=this.stencilFunc),this.stencilRef!==0&&(i.stencilRef=this.stencilRef),this.stencilFuncMask!==255&&(i.stencilFuncMask=this.stencilFuncMask),this.stencilFail!==os&&(i.stencilFail=this.stencilFail),this.stencilZFail!==os&&(i.stencilZFail=this.stencilZFail),this.stencilZPass!==os&&(i.stencilZPass=this.stencilZPass),this.stencilWrite===!0&&(i.stencilWrite=this.stencilWrite),this.rotation!==void 0&&this.rotation!==0&&(i.rotation=this.rotation),this.polygonOffset===!0&&(i.polygonOffset=!0),this.polygonOffsetFactor!==0&&(i.polygonOffsetFactor=this.polygonOffsetFactor),this.polygonOffsetUnits!==0&&(i.polygonOffsetUnits=this.polygonOffsetUnits),this.linewidth!==void 0&&this.linewidth!==1&&(i.linewidth=this.linewidth),this.dashSize!==void 0&&(i.dashSize=this.dashSize),this.gapSize!==void 0&&(i.gapSize=this.gapSize),this.scale!==void 0&&(i.scale=this.scale),this.dithering===!0&&(i.dithering=!0),this.alphaTest>0&&(i.alphaTest=this.alphaTest),this.alphaHash===!0&&(i.alphaHash=!0),this.alphaToCoverage===!0&&(i.alphaToCoverage=!0),this.premultipliedAlpha===!0&&(i.premultipliedAlpha=!0),this.forceSinglePass===!0&&(i.forceSinglePass=!0),this.wireframe===!0&&(i.wireframe=!0),this.wireframeLinewidth>1&&(i.wireframeLinewidth=this.wireframeLinewidth),this.wireframeLinecap!=="round"&&(i.wireframeLinecap=this.wireframeLinecap),this.wireframeLinejoin!=="round"&&(i.wireframeLinejoin=this.wireframeLinejoin),this.flatShading===!0&&(i.flatShading=!0),this.visible===!1&&(i.visible=!1),this.toneMapped===!1&&(i.toneMapped=!1),this.fog===!1&&(i.fog=!1),Object.keys(this.userData).length>0&&(i.userData=this.userData);function s(r){let o=[];for(let a in r){let l=r[a];delete l.metadata,o.push(l)}return o}if(t){let r=s(e.textures),o=s(e.images);r.length>0&&(i.textures=r),o.length>0&&(i.images=o)}return i}clone(){return new this.constructor().copy(this)}copy(e){this.name=e.name,this.blending=e.blending,this.side=e.side,this.vertexColors=e.vertexColors,this.opacity=e.opacity,this.transparent=e.transparent,this.blendSrc=e.blendSrc,this.blendDst=e.blendDst,this.blendEquation=e.blendEquation,this.blendSrcAlpha=e.blendSrcAlpha,this.blendDstAlpha=e.blendDstAlpha,this.blendEquationAlpha=e.blendEquationAlpha,this.blendColor.copy(e.blendColor),this.blendAlpha=e.blendAlpha,this.depthFunc=e.depthFunc,this.depthTest=e.depthTest,this.depthWrite=e.depthWrite,this.stencilWriteMask=e.stencilWriteMask,this.stencilFunc=e.stencilFunc,this.stencilRef=e.stencilRef,this.stencilFuncMask=e.stencilFuncMask,this.stencilFail=e.stencilFail,this.stencilZFail=e.stencilZFail,this.stencilZPass=e.stencilZPass,this.stencilWrite=e.stencilWrite;let t=e.clippingPlanes,i=null;if(t!==null){let s=t.length;i=new Array(s);for(let r=0;r!==s;++r)i[r]=t[r].clone()}return this.clippingPlanes=i,this.clipIntersection=e.clipIntersection,this.clipShadows=e.clipShadows,this.shadowSide=e.shadowSide,this.colorWrite=e.colorWrite,this.precision=e.precision,this.polygonOffset=e.polygonOffset,this.polygonOffsetFactor=e.polygonOffsetFactor,this.polygonOffsetUnits=e.polygonOffsetUnits,this.dithering=e.dithering,this.alphaTest=e.alphaTest,this.alphaHash=e.alphaHash,this.alphaToCoverage=e.alphaToCoverage,this.premultipliedAlpha=e.premultipliedAlpha,this.forceSinglePass=e.forceSinglePass,this.visible=e.visible,this.toneMapped=e.toneMapped,this.userData=JSON.parse(JSON.stringify(e.userData)),this}dispose(){this.dispatchEvent({type:"dispose"})}set needsUpdate(e){e===!0&&this.version++}},$o=class extends Us{constructor(e){super(),this.isMeshBasicMaterial=!0,this.type="MeshBasicMaterial",this.color=new We(16777215),this.map=null,this.lightMap=null,this.lightMapIntensity=1,this.aoMap=null,this.aoMapIntensity=1,this.specularMap=null,this.alphaMap=null,this.envMap=null,this.combine=gm,this.reflectivity=1,this.refractionRatio=.98,this.wireframe=!1,this.wireframeLinewidth=1,this.wireframeLinecap="round",this.wireframeLinejoin="round",this.fog=!0,this.setValues(e)}copy(e){return super.copy(e),this.color.copy(e.color),this.map=e.map,this.lightMap=e.lightMap,this.lightMapIntensity=e.lightMapIntensity,this.aoMap=e.aoMap,this.aoMapIntensity=e.aoMapIntensity,this.specularMap=e.specularMap,this.alphaMap=e.alphaMap,this.envMap=e.envMap,this.combine=e.combine,this.reflectivity=e.reflectivity,this.refractionRatio=e.refractionRatio,this.wireframe=e.wireframe,this.wireframeLinewidth=e.wireframeLinewidth,this.wireframeLinecap=e.wireframeLinecap,this.wireframeLinejoin=e.wireframeLinejoin,this.fog=e.fog,this}};var ct=new R,Eo=new Ze,jt=class{constructor(e,t,i=!1){if(Array.isArray(e))throw new TypeError("THREE.BufferAttribute: array should be a Typed Array.");this.isBufferAttribute=!0,this.name="",this.array=e,this.itemSize=t,this.count=e!==void 0?e.length/t:0,this.normalized=i,this.usage=Cp,this._updateRange={offset:0,count:-1},this.updateRanges=[],this.gpuType=ni,this.version=0}onUploadCallback(){}set needsUpdate(e){e===!0&&this.version++}get updateRange(){return console.warn("THREE.BufferAttribute: updateRange() is deprecated and will be removed in r169. Use addUpdateRange() instead."),this._updateRange}setUsage(e){return this.usage=e,this}addUpdateRange(e,t){this.updateRanges.push({start:e,count:t})}clearUpdateRanges(){this.updateRanges.length=0}copy(e){return this.name=e.name,this.array=new e.array.constructor(e.array),this.itemSize=e.itemSize,this.count=e.count,this.normalized=e.normalized,this.usage=e.usage,this.gpuType=e.gpuType,this}copyAt(e,t,i){e*=this.itemSize,i*=t.itemSize;for(let s=0,r=this.itemSize;s<r;s++)this.array[e+s]=t.array[i+s];return this}copyArray(e){return this.array.set(e),this}applyMatrix3(e){if(this.itemSize===2)for(let t=0,i=this.count;t<i;t++)Eo.fromBufferAttribute(this,t),Eo.applyMatrix3(e),this.setXY(t,Eo.x,Eo.y);else if(this.itemSize===3)for(let t=0,i=this.count;t<i;t++)ct.fromBufferAttribute(this,t),ct.applyMatrix3(e),this.setXYZ(t,ct.x,ct.y,ct.z);return this}applyMatrix4(e){for(let t=0,i=this.count;t<i;t++)ct.fromBufferAttribute(this,t),ct.applyMatrix4(e),this.setXYZ(t,ct.x,ct.y,ct.z);return this}applyNormalMatrix(e){for(let t=0,i=this.count;t<i;t++)ct.fromBufferAttribute(this,t),ct.applyNormalMatrix(e),this.setXYZ(t,ct.x,ct.y,ct.z);return this}transformDirection(e){for(let t=0,i=this.count;t<i;t++)ct.fromBufferAttribute(this,t),ct.transformDirection(e),this.setXYZ(t,ct.x,ct.y,ct.z);return this}set(e,t=0){return this.array.set(e,t),this}getComponent(e,t){let i=this.array[e*this.itemSize+t];return this.normalized&&(i=dr(i,this.array)),i}setComponent(e,t,i){return this.normalized&&(i=Ot(i,this.array)),this.array[e*this.itemSize+t]=i,this}getX(e){let t=this.array[e*this.itemSize];return this.normalized&&(t=dr(t,this.array)),t}setX(e,t){return this.normalized&&(t=Ot(t,this.array)),this.array[e*this.itemSize]=t,this}getY(e){let t=this.array[e*this.itemSize+1];return this.normalized&&(t=dr(t,this.array)),t}setY(e,t){return this.normalized&&(t=Ot(t,this.array)),this.array[e*this.itemSize+1]=t,this}getZ(e){let t=this.array[e*this.itemSize+2];return this.normalized&&(t=dr(t,this.array)),t}setZ(e,t){return this.normalized&&(t=Ot(t,this.array)),this.array[e*this.itemSize+2]=t,this}getW(e){let t=this.array[e*this.itemSize+3];return this.normalized&&(t=dr(t,this.array)),t}setW(e,t){return this.normalized&&(t=Ot(t,this.array)),this.array[e*this.itemSize+3]=t,this}setXY(e,t,i){return e*=this.itemSize,this.normalized&&(t=Ot(t,this.array),i=Ot(i,this.array)),this.array[e+0]=t,this.array[e+1]=i,this}setXYZ(e,t,i,s){return e*=this.itemSize,this.normalized&&(t=Ot(t,this.array),i=Ot(i,this.array),s=Ot(s,this.array)),this.array[e+0]=t,this.array[e+1]=i,this.array[e+2]=s,this}setXYZW(e,t,i,s,r){return e*=this.itemSize,this.normalized&&(t=Ot(t,this.array),i=Ot(i,this.array),s=Ot(s,this.array),r=Ot(r,this.array)),this.array[e+0]=t,this.array[e+1]=i,this.array[e+2]=s,this.array[e+3]=r,this}onUpload(e){return this.onUploadCallback=e,this}clone(){return new this.constructor(this.array,this.itemSize).copy(this)}toJSON(){let e={itemSize:this.itemSize,type:this.array.constructor.name,array:Array.from(this.array),normalized:this.normalized};return this.name!==""&&(e.name=this.name),this.usage!==Cp&&(e.usage=this.usage),e}};var Ko=class extends jt{constructor(e,t,i){super(new Uint16Array(e),t,i)}};var jo=class extends jt{constructor(e,t,i){super(new Uint32Array(e),t,i)}};var Dn=class extends jt{constructor(e,t,i){super(new Float32Array(e),t,i)}};var zv=0,Jt=new Et,ac=new _n,ms=new R,Vt=new gn,_r=new gn,_t=new R,Di=class n extends ai{constructor(){super(),this.isBufferGeometry=!0,Object.defineProperty(this,"id",{value:zv++}),this.uuid=Tr(),this.name="",this.type="BufferGeometry",this.index=null,this.attributes={},this.morphAttributes={},this.morphTargetsRelative=!1,this.groups=[],this.boundingBox=null,this.boundingSphere=null,this.drawRange={start:0,count:1/0},this.userData={}}getIndex(){return this.index}setIndex(e){return Array.isArray(e)?this.index=new(Am(e)?jo:Ko)(e,1):this.index=e,this}getAttribute(e){return this.attributes[e]}setAttribute(e,t){return this.attributes[e]=t,this}deleteAttribute(e){return delete this.attributes[e],this}hasAttribute(e){return this.attributes[e]!==void 0}addGroup(e,t,i=0){this.groups.push({start:e,count:t,materialIndex:i})}clearGroups(){this.groups=[]}setDrawRange(e,t){this.drawRange.start=e,this.drawRange.count=t}applyMatrix4(e){let t=this.attributes.position;t!==void 0&&(t.applyMatrix4(e),t.needsUpdate=!0);let i=this.attributes.normal;if(i!==void 0){let r=new Fe().getNormalMatrix(e);i.applyNormalMatrix(r),i.needsUpdate=!0}let s=this.attributes.tangent;return s!==void 0&&(s.transformDirection(e),s.needsUpdate=!0),this.boundingBox!==null&&this.computeBoundingBox(),this.boundingSphere!==null&&this.computeBoundingSphere(),this}applyQuaternion(e){return Jt.makeRotationFromQuaternion(e),this.applyMatrix4(Jt),this}rotateX(e){return Jt.makeRotationX(e),this.applyMatrix4(Jt),this}rotateY(e){return Jt.makeRotationY(e),this.applyMatrix4(Jt),this}rotateZ(e){return Jt.makeRotationZ(e),this.applyMatrix4(Jt),this}translate(e,t,i){return Jt.makeTranslation(e,t,i),this.applyMatrix4(Jt),this}scale(e,t,i){return Jt.makeScale(e,t,i),this.applyMatrix4(Jt),this}lookAt(e){return ac.lookAt(e),ac.updateMatrix(),this.applyMatrix4(ac.matrix),this}center(){return this.computeBoundingBox(),this.boundingBox.getCenter(ms).negate(),this.translate(ms.x,ms.y,ms.z),this}setFromPoints(e){let t=[];for(let i=0,s=e.length;i<s;i++){let r=e[i];t.push(r.x,r.y,r.z||0)}return this.setAttribute("position",new Dn(t,3)),this}computeBoundingBox(){this.boundingBox===null&&(this.boundingBox=new gn);let e=this.attributes.position,t=this.morphAttributes.position;if(e&&e.isGLBufferAttribute){console.error('THREE.BufferGeometry.computeBoundingBox(): GLBufferAttribute requires a manual bounding box. Alternatively set "mesh.frustumCulled" to "false".',this),this.boundingBox.set(new R(-1/0,-1/0,-1/0),new R(1/0,1/0,1/0));return}if(e!==void 0){if(this.boundingBox.setFromBufferAttribute(e),t)for(let i=0,s=t.length;i<s;i++){let r=t[i];Vt.setFromBufferAttribute(r),this.morphTargetsRelative?(_t.addVectors(this.boundingBox.min,Vt.min),this.boundingBox.expandByPoint(_t),_t.addVectors(this.boundingBox.max,Vt.max),this.boundingBox.expandByPoint(_t)):(this.boundingBox.expandByPoint(Vt.min),this.boundingBox.expandByPoint(Vt.max))}}else this.boundingBox.makeEmpty();(isNaN(this.boundingBox.min.x)||isNaN(this.boundingBox.min.y)||isNaN(this.boundingBox.min.z))&&console.error('THREE.BufferGeometry.computeBoundingBox(): Computed min/max have NaN values. The "position" attribute is likely to have NaN values.',this)}computeBoundingSphere(){this.boundingSphere===null&&(this.boundingSphere=new Sr);let e=this.attributes.position,t=this.morphAttributes.position;if(e&&e.isGLBufferAttribute){console.error('THREE.BufferGeometry.computeBoundingSphere(): GLBufferAttribute requires a manual bounding sphere. Alternatively set "mesh.frustumCulled" to "false".',this),this.boundingSphere.set(new R,1/0);return}if(e){let i=this.boundingSphere.center;if(Vt.setFromBufferAttribute(e),t)for(let r=0,o=t.length;r<o;r++){let a=t[r];_r.setFromBufferAttribute(a),this.morphTargetsRelative?(_t.addVectors(Vt.min,_r.min),Vt.expandByPoint(_t),_t.addVectors(Vt.max,_r.max),Vt.expandByPoint(_t)):(Vt.expandByPoint(_r.min),Vt.expandByPoint(_r.max))}Vt.getCenter(i);let s=0;for(let r=0,o=e.count;r<o;r++)_t.fromBufferAttribute(e,r),s=Math.max(s,i.distanceToSquared(_t));if(t)for(let r=0,o=t.length;r<o;r++){let a=t[r],l=this.morphTargetsRelative;for(let c=0,h=a.count;c<h;c++)_t.fromBufferAttribute(a,c),l&&(ms.fromBufferAttribute(e,c),_t.add(ms)),s=Math.max(s,i.distanceToSquared(_t))}this.boundingSphere.radius=Math.sqrt(s),isNaN(this.boundingSphere.radius)&&console.error('THREE.BufferGeometry.computeBoundingSphere(): Computed radius is NaN. The "position" attribute is likely to have NaN values.',this)}}computeTangents(){let e=this.index,t=this.attributes;if(e===null||t.position===void 0||t.normal===void 0||t.uv===void 0){console.error("THREE.BufferGeometry: .computeTangents() failed. Missing required attributes (index, position, normal or uv)");return}let i=e.array,s=t.position.array,r=t.normal.array,o=t.uv.array,a=s.length/3;this.hasAttribute("tangent")===!1&&this.setAttribute("tangent",new jt(new Float32Array(4*a),4));let l=this.getAttribute("tangent").array,c=[],h=[];for(let w=0;w<a;w++)c[w]=new R,h[w]=new R;let u=new R,f=new R,d=new R,g=new Ze,_=new Ze,m=new Ze,p=new R,E=new R;function x(w,k,Z){u.fromArray(s,w*3),f.fromArray(s,k*3),d.fromArray(s,Z*3),g.fromArray(o,w*2),_.fromArray(o,k*2),m.fromArray(o,Z*2),f.sub(u),d.sub(u),_.sub(g),m.sub(g);let ne=1/(_.x*m.y-m.x*_.y);isFinite(ne)&&(p.copy(f).multiplyScalar(m.y).addScaledVector(d,-_.y).multiplyScalar(ne),E.copy(d).multiplyScalar(_.x).addScaledVector(f,-m.x).multiplyScalar(ne),c[w].add(p),c[k].add(p),c[Z].add(p),h[w].add(E),h[k].add(E),h[Z].add(E))}let b=this.groups;b.length===0&&(b=[{start:0,count:i.length}]);for(let w=0,k=b.length;w<k;++w){let Z=b[w],ne=Z.start,L=Z.count;for(let B=ne,V=ne+L;B<V;B+=3)x(i[B+0],i[B+1],i[B+2])}let P=new R,A=new R,T=new R,W=new R;function M(w){T.fromArray(r,w*3),W.copy(T);let k=c[w];P.copy(k),P.sub(T.multiplyScalar(T.dot(k))).normalize(),A.crossVectors(W,k);let ne=A.dot(h[w])<0?-1:1;l[w*4]=P.x,l[w*4+1]=P.y,l[w*4+2]=P.z,l[w*4+3]=ne}for(let w=0,k=b.length;w<k;++w){let Z=b[w],ne=Z.start,L=Z.count;for(let B=ne,V=ne+L;B<V;B+=3)M(i[B+0]),M(i[B+1]),M(i[B+2])}}computeVertexNormals(){let e=this.index,t=this.getAttribute("position");if(t!==void 0){let i=this.getAttribute("normal");if(i===void 0)i=new jt(new Float32Array(t.count*3),3),this.setAttribute("normal",i);else for(let f=0,d=i.count;f<d;f++)i.setXYZ(f,0,0,0);let s=new R,r=new R,o=new R,a=new R,l=new R,c=new R,h=new R,u=new R;if(e)for(let f=0,d=e.count;f<d;f+=3){let g=e.getX(f+0),_=e.getX(f+1),m=e.getX(f+2);s.fromBufferAttribute(t,g),r.fromBufferAttribute(t,_),o.fromBufferAttribute(t,m),h.subVectors(o,r),u.subVectors(s,r),h.cross(u),a.fromBufferAttribute(i,g),l.fromBufferAttribute(i,_),c.fromBufferAttribute(i,m),a.add(h),l.add(h),c.add(h),i.setXYZ(g,a.x,a.y,a.z),i.setXYZ(_,l.x,l.y,l.z),i.setXYZ(m,c.x,c.y,c.z)}else for(let f=0,d=t.count;f<d;f+=3)s.fromBufferAttribute(t,f+0),r.fromBufferAttribute(t,f+1),o.fromBufferAttribute(t,f+2),h.subVectors(o,r),u.subVectors(s,r),h.cross(u),i.setXYZ(f+0,h.x,h.y,h.z),i.setXYZ(f+1,h.x,h.y,h.z),i.setXYZ(f+2,h.x,h.y,h.z);this.normalizeNormals(),i.needsUpdate=!0}}normalizeNormals(){let e=this.attributes.normal;for(let t=0,i=e.count;t<i;t++)_t.fromBufferAttribute(e,t),_t.normalize(),e.setXYZ(t,_t.x,_t.y,_t.z)}toNonIndexed(){function e(a,l){let c=a.array,h=a.itemSize,u=a.normalized,f=new c.constructor(l.length*h),d=0,g=0;for(let _=0,m=l.length;_<m;_++){a.isInterleavedBufferAttribute?d=l[_]*a.data.stride+a.offset:d=l[_]*h;for(let p=0;p<h;p++)f[g++]=c[d++]}return new jt(f,h,u)}if(this.index===null)return console.warn("THREE.BufferGeometry.toNonIndexed(): BufferGeometry is already non-indexed."),this;let t=new n,i=this.index.array,s=this.attributes;for(let a in s){let l=s[a],c=e(l,i);t.setAttribute(a,c)}let r=this.morphAttributes;for(let a in r){let l=[],c=r[a];for(let h=0,u=c.length;h<u;h++){let f=c[h],d=e(f,i);l.push(d)}t.morphAttributes[a]=l}t.morphTargetsRelative=this.morphTargetsRelative;let o=this.groups;for(let a=0,l=o.length;a<l;a++){let c=o[a];t.addGroup(c.start,c.count,c.materialIndex)}return t}toJSON(){let e={metadata:{version:4.6,type:"BufferGeometry",generator:"BufferGeometry.toJSON"}};if(e.uuid=this.uuid,e.type=this.type,this.name!==""&&(e.name=this.name),Object.keys(this.userData).length>0&&(e.userData=this.userData),this.parameters!==void 0){let l=this.parameters;for(let c in l)l[c]!==void 0&&(e[c]=l[c]);return e}e.data={attributes:{}};let t=this.index;t!==null&&(e.data.index={type:t.array.constructor.name,array:Array.prototype.slice.call(t.array)});let i=this.attributes;for(let l in i){let c=i[l];e.data.attributes[l]=c.toJSON(e.data)}let s={},r=!1;for(let l in this.morphAttributes){let c=this.morphAttributes[l],h=[];for(let u=0,f=c.length;u<f;u++){let d=c[u];h.push(d.toJSON(e.data))}h.length>0&&(s[l]=h,r=!0)}r&&(e.data.morphAttributes=s,e.data.morphTargetsRelative=this.morphTargetsRelative);let o=this.groups;o.length>0&&(e.data.groups=JSON.parse(JSON.stringify(o)));let a=this.boundingSphere;return a!==null&&(e.data.boundingSphere={center:a.center.toArray(),radius:a.radius}),e}clone(){return new this.constructor().copy(this)}copy(e){this.index=null,this.attributes={},this.morphAttributes={},this.groups=[],this.boundingBox=null,this.boundingSphere=null;let t={};this.name=e.name;let i=e.index;i!==null&&this.setIndex(i.clone(t));let s=e.attributes;for(let c in s){let h=s[c];this.setAttribute(c,h.clone(t))}let r=e.morphAttributes;for(let c in r){let h=[],u=r[c];for(let f=0,d=u.length;f<d;f++)h.push(u[f].clone(t));this.morphAttributes[c]=h}this.morphTargetsRelative=e.morphTargetsRelative;let o=e.groups;for(let c=0,h=o.length;c<h;c++){let u=o[c];this.addGroup(u.start,u.count,u.materialIndex)}let a=e.boundingBox;a!==null&&(this.boundingBox=a.clone());let l=e.boundingSphere;return l!==null&&(this.boundingSphere=l.clone()),this.drawRange.start=e.drawRange.start,this.drawRange.count=e.drawRange.count,this.userData=e.userData,this}dispose(){this.dispatchEvent({type:"dispose"})}},Hp=new Et,Ai=new wr,bo=new Sr,Gp=new R,gs=new R,_s=new R,ys=new R,lc=new R,To=new R,Ao=new Ze,Co=new Ze,Ro=new Ze,Wp=new R,qp=new R,Xp=new R,Po=new R,Lo=new R,mn=class extends _n{constructor(e=new Di,t=new $o){super(),this.isMesh=!0,this.type="Mesh",this.geometry=e,this.material=t,this.updateMorphTargets()}copy(e,t){return super.copy(e,t),e.morphTargetInfluences!==void 0&&(this.morphTargetInfluences=e.morphTargetInfluences.slice()),e.morphTargetDictionary!==void 0&&(this.morphTargetDictionary=Object.assign({},e.morphTargetDictionary)),this.material=Array.isArray(e.material)?e.material.slice():e.material,this.geometry=e.geometry,this}updateMorphTargets(){let t=this.geometry.morphAttributes,i=Object.keys(t);if(i.length>0){let s=t[i[0]];if(s!==void 0){this.morphTargetInfluences=[],this.morphTargetDictionary={};for(let r=0,o=s.length;r<o;r++){let a=s[r].name||String(r);this.morphTargetInfluences.push(0),this.morphTargetDictionary[a]=r}}}}getVertexPosition(e,t){let i=this.geometry,s=i.attributes.position,r=i.morphAttributes.position,o=i.morphTargetsRelative;t.fromBufferAttribute(s,e);let a=this.morphTargetInfluences;if(r&&a){To.set(0,0,0);for(let l=0,c=r.length;l<c;l++){let h=a[l],u=r[l];h!==0&&(lc.fromBufferAttribute(u,e),o?To.addScaledVector(lc,h):To.addScaledVector(lc.sub(t),h))}t.add(To)}return t}raycast(e,t){let i=this.geometry,s=this.material,r=this.matrixWorld;s!==void 0&&(i.boundingSphere===null&&i.computeBoundingSphere(),bo.copy(i.boundingSphere),bo.applyMatrix4(r),Ai.copy(e.ray).recast(e.near),!(bo.containsPoint(Ai.origin)===!1&&(Ai.intersectSphere(bo,Gp)===null||Ai.origin.distanceToSquared(Gp)>(e.far-e.near)**2))&&(Hp.copy(r).invert(),Ai.copy(e.ray).applyMatrix4(Hp),!(i.boundingBox!==null&&Ai.intersectsBox(i.boundingBox)===!1)&&this._computeIntersections(e,t,Ai)))}_computeIntersections(e,t,i){let s,r=this.geometry,o=this.material,a=r.index,l=r.attributes.position,c=r.attributes.uv,h=r.attributes.uv1,u=r.attributes.normal,f=r.groups,d=r.drawRange;if(a!==null)if(Array.isArray(o))for(let g=0,_=f.length;g<_;g++){let m=f[g],p=o[m.materialIndex],E=Math.max(m.start,d.start),x=Math.min(a.count,Math.min(m.start+m.count,d.start+d.count));for(let b=E,P=x;b<P;b+=3){let A=a.getX(b),T=a.getX(b+1),W=a.getX(b+2);s=Io(this,p,e,i,c,h,u,A,T,W),s&&(s.faceIndex=Math.floor(b/3),s.face.materialIndex=m.materialIndex,t.push(s))}}else{let g=Math.max(0,d.start),_=Math.min(a.count,d.start+d.count);for(let m=g,p=_;m<p;m+=3){let E=a.getX(m),x=a.getX(m+1),b=a.getX(m+2);s=Io(this,o,e,i,c,h,u,E,x,b),s&&(s.faceIndex=Math.floor(m/3),t.push(s))}}else if(l!==void 0)if(Array.isArray(o))for(let g=0,_=f.length;g<_;g++){let m=f[g],p=o[m.materialIndex],E=Math.max(m.start,d.start),x=Math.min(l.count,Math.min(m.start+m.count,d.start+d.count));for(let b=E,P=x;b<P;b+=3){let A=b,T=b+1,W=b+2;s=Io(this,p,e,i,c,h,u,A,T,W),s&&(s.faceIndex=Math.floor(b/3),s.face.materialIndex=m.materialIndex,t.push(s))}}else{let g=Math.max(0,d.start),_=Math.min(l.count,d.start+d.count);for(let m=g,p=_;m<p;m+=3){let E=m,x=m+1,b=m+2;s=Io(this,o,e,i,c,h,u,E,x,b),s&&(s.faceIndex=Math.floor(m/3),t.push(s))}}}};function Vv(n,e,t,i,s,r,o,a){let l;if(e.side===Bt?l=i.intersectTriangle(o,r,s,!0,a):l=i.intersectTriangle(s,r,o,e.side===oi,a),l===null)return null;Lo.copy(a),Lo.applyMatrix4(n.matrixWorld);let c=t.ray.origin.distanceTo(Lo);return c<t.near||c>t.far?null:{distance:c,point:Lo.clone(),object:n}}function Io(n,e,t,i,s,r,o,a,l,c){n.getVertexPosition(a,gs),n.getVertexPosition(l,_s),n.getVertexPosition(c,ys);let h=Vv(n,e,t,i,gs,_s,ys,Po);if(h){s&&(Ao.fromBufferAttribute(s,a),Co.fromBufferAttribute(s,l),Ro.fromBufferAttribute(s,c),h.uv=Ss.getInterpolation(Po,gs,_s,ys,Ao,Co,Ro,new Ze)),r&&(Ao.fromBufferAttribute(r,a),Co.fromBufferAttribute(r,l),Ro.fromBufferAttribute(r,c),h.uv1=Ss.getInterpolation(Po,gs,_s,ys,Ao,Co,Ro,new Ze),h.uv2=h.uv1),o&&(Wp.fromBufferAttribute(o,a),qp.fromBufferAttribute(o,l),Xp.fromBufferAttribute(o,c),h.normal=Ss.getInterpolation(Po,gs,_s,ys,Wp,qp,Xp,new R),h.normal.dot(i.direction)>0&&h.normal.multiplyScalar(-1));let u={a,b:l,c,normal:new R,materialIndex:0};Ss.getNormal(gs,_s,ys,u.normal),h.face=u}return h}var Er=class n extends Di{constructor(e=1,t=1,i=1,s=1,r=1,o=1){super(),this.type="BoxGeometry",this.parameters={width:e,height:t,depth:i,widthSegments:s,heightSegments:r,depthSegments:o};let a=this;s=Math.floor(s),r=Math.floor(r),o=Math.floor(o);let l=[],c=[],h=[],u=[],f=0,d=0;g("z","y","x",-1,-1,i,t,e,o,r,0),g("z","y","x",1,-1,i,t,-e,o,r,1),g("x","z","y",1,1,e,i,t,s,o,2),g("x","z","y",1,-1,e,i,-t,s,o,3),g("x","y","z",1,-1,e,t,i,s,r,4),g("x","y","z",-1,-1,e,t,-i,s,r,5),this.setIndex(l),this.setAttribute("position",new Dn(c,3)),this.setAttribute("normal",new Dn(h,3)),this.setAttribute("uv",new Dn(u,2));function g(_,m,p,E,x,b,P,A,T,W,M){let w=b/T,k=P/W,Z=b/2,ne=P/2,L=A/2,B=T+1,V=W+1,q=0,G=0,H=new R;for(let $=0;$<V;$++){let Q=$*k-ne;for(let ce=0;ce<B;ce++){let z=ce*w-Z;H[_]=z*E,H[m]=Q*x,H[p]=L,c.push(H.x,H.y,H.z),H[_]=0,H[m]=0,H[p]=A>0?1:-1,h.push(H.x,H.y,H.z),u.push(ce/T),u.push(1-$/W),q+=1}}for(let $=0;$<W;$++)for(let Q=0;Q<T;Q++){let ce=f+Q+B*$,z=f+Q+B*($+1),X=f+(Q+1)+B*($+1),ae=f+(Q+1)+B*$;l.push(ce,z,ae),l.push(z,X,ae),G+=6}a.addGroup(d,G,M),d+=G,f+=q}}copy(e){return super.copy(e),this.parameters=Object.assign({},e.parameters),this}static fromJSON(e){return new n(e.width,e.height,e.depth,e.widthSegments,e.heightSegments,e.depthSegments)}};function Ns(n){let e={};for(let t in n){e[t]={};for(let i in n[t]){let s=n[t][i];s&&(s.isColor||s.isMatrix3||s.isMatrix4||s.isVector2||s.isVector3||s.isVector4||s.isTexture||s.isQuaternion)?s.isRenderTargetTexture?(console.warn("UniformsUtils: Textures of render targets cannot be cloned via cloneUniforms() or mergeUniforms()."),e[t][i]=null):e[t][i]=s.clone():Array.isArray(s)?e[t][i]=s.slice():e[t][i]=s}}return e}function Pt(n){let e={};for(let t=0;t<n.length;t++){let i=Ns(n[t]);for(let s in i)e[s]=i[s]}return e}function Hv(n){let e=[];for(let t=0;t<n.length;t++)e.push(n[t].clone());return e}function Rm(n){return n.getRenderTarget()===null?n.outputColorSpace:Ye.workingColorSpace}var Gv={clone:Ns,merge:Pt},Wv=`void main() {
	gl_Position = projectionMatrix * modelViewMatrix * vec4( position, 1.0 );
}`,qv=`void main() {
	gl_FragColor = vec4( 1.0, 0.0, 0.0, 1.0 );
}`,Fn=class extends Us{constructor(e){super(),this.isShaderMaterial=!0,this.type="ShaderMaterial",this.defines={},this.uniforms={},this.uniformsGroups=[],this.vertexShader=Wv,this.fragmentShader=qv,this.linewidth=1,this.wireframe=!1,this.wireframeLinewidth=1,this.fog=!1,this.lights=!1,this.clipping=!1,this.forceSinglePass=!0,this.extensions={derivatives:!1,fragDepth:!1,drawBuffers:!1,shaderTextureLOD:!1,clipCullDistance:!1},this.defaultAttributeValues={color:[1,1,1],uv:[0,0],uv1:[0,0]},this.index0AttributeName=void 0,this.uniformsNeedUpdate=!1,this.glslVersion=null,e!==void 0&&this.setValues(e)}copy(e){return super.copy(e),this.fragmentShader=e.fragmentShader,this.vertexShader=e.vertexShader,this.uniforms=Ns(e.uniforms),this.uniformsGroups=Hv(e.uniformsGroups),this.defines=Object.assign({},e.defines),this.wireframe=e.wireframe,this.wireframeLinewidth=e.wireframeLinewidth,this.fog=e.fog,this.lights=e.lights,this.clipping=e.clipping,this.extensions=Object.assign({},e.extensions),this.glslVersion=e.glslVersion,this}toJSON(e){let t=super.toJSON(e);t.glslVersion=this.glslVersion,t.uniforms={};for(let s in this.uniforms){let o=this.uniforms[s].value;o&&o.isTexture?t.uniforms[s]={type:"t",value:o.toJSON(e).uuid}:o&&o.isColor?t.uniforms[s]={type:"c",value:o.getHex()}:o&&o.isVector2?t.uniforms[s]={type:"v2",value:o.toArray()}:o&&o.isVector3?t.uniforms[s]={type:"v3",value:o.toArray()}:o&&o.isVector4?t.uniforms[s]={type:"v4",value:o.toArray()}:o&&o.isMatrix3?t.uniforms[s]={type:"m3",value:o.toArray()}:o&&o.isMatrix4?t.uniforms[s]={type:"m4",value:o.toArray()}:t.uniforms[s]={value:o}}Object.keys(this.defines).length>0&&(t.defines=this.defines),t.vertexShader=this.vertexShader,t.fragmentShader=this.fragmentShader,t.lights=this.lights,t.clipping=this.clipping;let i={};for(let s in this.extensions)this.extensions[s]===!0&&(i[s]=!0);return Object.keys(i).length>0&&(t.extensions=i),t}},Qo=class extends _n{constructor(){super(),this.isCamera=!0,this.type="Camera",this.matrixWorldInverse=new Et,this.projectionMatrix=new Et,this.projectionMatrixInverse=new Et,this.coordinateSystem=Nn}copy(e,t){return super.copy(e,t),this.matrixWorldInverse.copy(e.matrixWorldInverse),this.projectionMatrix.copy(e.projectionMatrix),this.projectionMatrixInverse.copy(e.projectionMatrixInverse),this.coordinateSystem=e.coordinateSystem,this}getWorldDirection(e){return super.getWorldDirection(e).negate()}updateMatrixWorld(e){super.updateMatrixWorld(e),this.matrixWorldInverse.copy(this.matrixWorld).invert()}updateWorldMatrix(e,t){super.updateWorldMatrix(e,t),this.matrixWorldInverse.copy(this.matrixWorld).invert()}clone(){return new this.constructor().copy(this)}},Ht=class extends Qo{constructor(e=50,t=1,i=.1,s=2e3){super(),this.isPerspectiveCamera=!0,this.type="PerspectiveCamera",this.fov=e,this.zoom=1,this.near=i,this.far=s,this.focus=10,this.aspect=t,this.view=null,this.filmGauge=35,this.filmOffset=0,this.updateProjectionMatrix()}copy(e,t){return super.copy(e,t),this.fov=e.fov,this.zoom=e.zoom,this.near=e.near,this.far=e.far,this.focus=e.focus,this.aspect=e.aspect,this.view=e.view===null?null:Object.assign({},e.view),this.filmGauge=e.filmGauge,this.filmOffset=e.filmOffset,this}setFocalLength(e){let t=.5*this.getFilmHeight()/e;this.fov=Sc*2*Math.atan(t),this.updateProjectionMatrix()}getFocalLength(){let e=Math.tan(ql*.5*this.fov);return .5*this.getFilmHeight()/e}getEffectiveFOV(){return Sc*2*Math.atan(Math.tan(ql*.5*this.fov)/this.zoom)}getFilmWidth(){return this.filmGauge*Math.min(this.aspect,1)}getFilmHeight(){return this.filmGauge/Math.max(this.aspect,1)}setViewOffset(e,t,i,s,r,o){this.aspect=e/t,this.view===null&&(this.view={enabled:!0,fullWidth:1,fullHeight:1,offsetX:0,offsetY:0,width:1,height:1}),this.view.enabled=!0,this.view.fullWidth=e,this.view.fullHeight=t,this.view.offsetX=i,this.view.offsetY=s,this.view.width=r,this.view.height=o,this.updateProjectionMatrix()}clearViewOffset(){this.view!==null&&(this.view.enabled=!1),this.updateProjectionMatrix()}updateProjectionMatrix(){let e=this.near,t=e*Math.tan(ql*.5*this.fov)/this.zoom,i=2*t,s=this.aspect*i,r=-.5*s,o=this.view;if(this.view!==null&&this.view.enabled){let l=o.fullWidth,c=o.fullHeight;r+=o.offsetX*s/l,t-=o.offsetY*i/c,s*=o.width/l,i*=o.height/c}let a=this.filmOffset;a!==0&&(r+=e*a/this.getFilmWidth()),this.projectionMatrix.makePerspective(r,r+s,t,t-i,e,this.far,this.coordinateSystem),this.projectionMatrixInverse.copy(this.projectionMatrix).invert()}toJSON(e){let t=super.toJSON(e);return t.object.fov=this.fov,t.object.zoom=this.zoom,t.object.near=this.near,t.object.far=this.far,t.object.focus=this.focus,t.object.aspect=this.aspect,this.view!==null&&(t.object.view=Object.assign({},this.view)),t.object.filmGauge=this.filmGauge,t.object.filmOffset=this.filmOffset,t}},xs=-90,vs=1,Tc=class extends _n{constructor(e,t,i){super(),this.type="CubeCamera",this.renderTarget=i,this.coordinateSystem=null,this.activeMipmapLevel=0;let s=new Ht(xs,vs,e,t);s.layers=this.layers,this.add(s);let r=new Ht(xs,vs,e,t);r.layers=this.layers,this.add(r);let o=new Ht(xs,vs,e,t);o.layers=this.layers,this.add(o);let a=new Ht(xs,vs,e,t);a.layers=this.layers,this.add(a);let l=new Ht(xs,vs,e,t);l.layers=this.layers,this.add(l);let c=new Ht(xs,vs,e,t);c.layers=this.layers,this.add(c)}updateCoordinateSystem(){let e=this.coordinateSystem,t=this.children.concat(),[i,s,r,o,a,l]=t;for(let c of t)this.remove(c);if(e===Nn)i.up.set(0,1,0),i.lookAt(1,0,0),s.up.set(0,1,0),s.lookAt(-1,0,0),r.up.set(0,0,-1),r.lookAt(0,1,0),o.up.set(0,0,1),o.lookAt(0,-1,0),a.up.set(0,1,0),a.lookAt(0,0,1),l.up.set(0,1,0),l.lookAt(0,0,-1);else if(e===Wo)i.up.set(0,-1,0),i.lookAt(-1,0,0),s.up.set(0,-1,0),s.lookAt(1,0,0),r.up.set(0,0,1),r.lookAt(0,1,0),o.up.set(0,0,-1),o.lookAt(0,-1,0),a.up.set(0,-1,0),a.lookAt(0,0,1),l.up.set(0,-1,0),l.lookAt(0,0,-1);else throw new Error("THREE.CubeCamera.updateCoordinateSystem(): Invalid coordinate system: "+e);for(let c of t)this.add(c),c.updateMatrixWorld()}update(e,t){this.parent===null&&this.updateMatrixWorld();let{renderTarget:i,activeMipmapLevel:s}=this;this.coordinateSystem!==e.coordinateSystem&&(this.coordinateSystem=e.coordinateSystem,this.updateCoordinateSystem());let[r,o,a,l,c,h]=this.children,u=e.getRenderTarget(),f=e.getActiveCubeFace(),d=e.getActiveMipmapLevel(),g=e.xr.enabled;e.xr.enabled=!1;let _=i.texture.generateMipmaps;i.texture.generateMipmaps=!1,e.setRenderTarget(i,0,s),e.render(t,r),e.setRenderTarget(i,1,s),e.render(t,o),e.setRenderTarget(i,2,s),e.render(t,a),e.setRenderTarget(i,3,s),e.render(t,l),e.setRenderTarget(i,4,s),e.render(t,c),i.texture.generateMipmaps=_,e.setRenderTarget(i,5,s),e.render(t,h),e.setRenderTarget(u,f,d),e.xr.enabled=g,i.texture.needsPMREMUpdate=!0}},ea=class extends an{constructor(e,t,i,s,r,o,a,l,c,h){e=e!==void 0?e:[],t=t!==void 0?t:Rs,super(e,t,i,s,r,o,a,l,c,h),this.isCubeTexture=!0,this.flipY=!1}get images(){return this.image}set images(e){this.image=e}},Ac=class extends Bn{constructor(e=1,t={}){super(e,e,t),this.isWebGLCubeRenderTarget=!0;let i={width:e,height:e,depth:1},s=[i,i,i,i,i,i];t.encoding!==void 0&&(yr("THREE.WebGLCubeRenderTarget: option.encoding has been replaced by option.colorSpace."),t.colorSpace=t.encoding===Ni?yt:Kt),this.texture=new ea(s,t.mapping,t.wrapS,t.wrapT,t.magFilter,t.minFilter,t.format,t.type,t.anisotropy,t.colorSpace),this.texture.isRenderTargetTexture=!0,this.texture.generateMipmaps=t.generateMipmaps!==void 0?t.generateMipmaps:!1,this.texture.minFilter=t.minFilter!==void 0?t.minFilter:$t}fromEquirectangularTexture(e,t){this.texture.type=t.type,this.texture.colorSpace=t.colorSpace,this.texture.generateMipmaps=t.generateMipmaps,this.texture.minFilter=t.minFilter,this.texture.magFilter=t.magFilter;let i={uniforms:{tEquirect:{value:null}},vertexShader:`

				varying vec3 vWorldDirection;

				vec3 transformDirection( in vec3 dir, in mat4 matrix ) {

					return normalize( ( matrix * vec4( dir, 0.0 ) ).xyz );

				}

				void main() {

					vWorldDirection = transformDirection( position, modelMatrix );

					#include <begin_vertex>
					#include <project_vertex>

				}
			`,fragmentShader:`

				uniform sampler2D tEquirect;

				varying vec3 vWorldDirection;

				#include <common>

				void main() {

					vec3 direction = normalize( vWorldDirection );

					vec2 sampleUV = equirectUv( direction );

					gl_FragColor = texture2D( tEquirect, sampleUV );

				}
			`},s=new Er(5,5,5),r=new Fn({name:"CubemapFromEquirect",uniforms:Ns(i.uniforms),vertexShader:i.vertexShader,fragmentShader:i.fragmentShader,side:Bt,blending:ii});r.uniforms.tEquirect.value=t;let o=new mn(s,r),a=t.minFilter;return t.minFilter===vr&&(t.minFilter=$t),new Tc(1,10,this).update(e,o),t.minFilter=a,o.geometry.dispose(),o.material.dispose(),this}clear(e,t,i,s){let r=e.getRenderTarget();for(let o=0;o<6;o++)e.setRenderTarget(this,o),e.clear(t,i,s);e.setRenderTarget(r)}},cc=new R,Xv=new R,Yv=new Fe,In=class{constructor(e=new R(1,0,0),t=0){this.isPlane=!0,this.normal=e,this.constant=t}set(e,t){return this.normal.copy(e),this.constant=t,this}setComponents(e,t,i,s){return this.normal.set(e,t,i),this.constant=s,this}setFromNormalAndCoplanarPoint(e,t){return this.normal.copy(e),this.constant=-t.dot(this.normal),this}setFromCoplanarPoints(e,t,i){let s=cc.subVectors(i,t).cross(Xv.subVectors(e,t)).normalize();return this.setFromNormalAndCoplanarPoint(s,e),this}copy(e){return this.normal.copy(e.normal),this.constant=e.constant,this}normalize(){let e=1/this.normal.length();return this.normal.multiplyScalar(e),this.constant*=e,this}negate(){return this.constant*=-1,this.normal.negate(),this}distanceToPoint(e){return this.normal.dot(e)+this.constant}distanceToSphere(e){return this.distanceToPoint(e.center)-e.radius}projectPoint(e,t){return t.copy(e).addScaledVector(this.normal,-this.distanceToPoint(e))}intersectLine(e,t){let i=e.delta(cc),s=this.normal.dot(i);if(s===0)return this.distanceToPoint(e.start)===0?t.copy(e.start):null;let r=-(e.start.dot(this.normal)+this.constant)/s;return r<0||r>1?null:t.copy(e.start).addScaledVector(i,r)}intersectsLine(e){let t=this.distanceToPoint(e.start),i=this.distanceToPoint(e.end);return t<0&&i>0||i<0&&t>0}intersectsBox(e){return e.intersectsPlane(this)}intersectsSphere(e){return e.intersectsPlane(this)}coplanarPoint(e){return e.copy(this.normal).multiplyScalar(-this.constant)}applyMatrix4(e,t){let i=t||Yv.getNormalMatrix(e),s=this.coplanarPoint(cc).applyMatrix4(e),r=this.normal.applyMatrix3(i).normalize();return this.constant=-s.dot(r),this}translate(e){return this.constant-=e.dot(this.normal),this}equals(e){return e.normal.equals(this.normal)&&e.constant===this.constant}clone(){return new this.constructor().copy(this)}},Ci=new Sr,Uo=new R,ta=class{constructor(e=new In,t=new In,i=new In,s=new In,r=new In,o=new In){this.planes=[e,t,i,s,r,o]}set(e,t,i,s,r,o){let a=this.planes;return a[0].copy(e),a[1].copy(t),a[2].copy(i),a[3].copy(s),a[4].copy(r),a[5].copy(o),this}copy(e){let t=this.planes;for(let i=0;i<6;i++)t[i].copy(e.planes[i]);return this}setFromProjectionMatrix(e,t=Nn){let i=this.planes,s=e.elements,r=s[0],o=s[1],a=s[2],l=s[3],c=s[4],h=s[5],u=s[6],f=s[7],d=s[8],g=s[9],_=s[10],m=s[11],p=s[12],E=s[13],x=s[14],b=s[15];if(i[0].setComponents(l-r,f-c,m-d,b-p).normalize(),i[1].setComponents(l+r,f+c,m+d,b+p).normalize(),i[2].setComponents(l+o,f+h,m+g,b+E).normalize(),i[3].setComponents(l-o,f-h,m-g,b-E).normalize(),i[4].setComponents(l-a,f-u,m-_,b-x).normalize(),t===Nn)i[5].setComponents(l+a,f+u,m+_,b+x).normalize();else if(t===Wo)i[5].setComponents(a,u,_,x).normalize();else throw new Error("THREE.Frustum.setFromProjectionMatrix(): Invalid coordinate system: "+t);return this}intersectsObject(e){if(e.boundingSphere!==void 0)e.boundingSphere===null&&e.computeBoundingSphere(),Ci.copy(e.boundingSphere).applyMatrix4(e.matrixWorld);else{let t=e.geometry;t.boundingSphere===null&&t.computeBoundingSphere(),Ci.copy(t.boundingSphere).applyMatrix4(e.matrixWorld)}return this.intersectsSphere(Ci)}intersectsSprite(e){return Ci.center.set(0,0,0),Ci.radius=.7071067811865476,Ci.applyMatrix4(e.matrixWorld),this.intersectsSphere(Ci)}intersectsSphere(e){let t=this.planes,i=e.center,s=-e.radius;for(let r=0;r<6;r++)if(t[r].distanceToPoint(i)<s)return!1;return!0}intersectsBox(e){let t=this.planes;for(let i=0;i<6;i++){let s=t[i];if(Uo.x=s.normal.x>0?e.max.x:e.min.x,Uo.y=s.normal.y>0?e.max.y:e.min.y,Uo.z=s.normal.z>0?e.max.z:e.min.z,s.distanceToPoint(Uo)<0)return!1}return!0}containsPoint(e){let t=this.planes;for(let i=0;i<6;i++)if(t[i].distanceToPoint(e)<0)return!1;return!0}clone(){return new this.constructor().copy(this)}};function Pm(){let n=null,e=!1,t=null,i=null;function s(r,o){t(r,o),i=n.requestAnimationFrame(s)}return{start:function(){e!==!0&&t!==null&&(i=n.requestAnimationFrame(s),e=!0)},stop:function(){n.cancelAnimationFrame(i),e=!1},setAnimationLoop:function(r){t=r},setContext:function(r){n=r}}}function Zv(n,e){let t=e.isWebGL2,i=new WeakMap;function s(c,h){let u=c.array,f=c.usage,d=u.byteLength,g=n.createBuffer();n.bindBuffer(h,g),n.bufferData(h,u,f),c.onUploadCallback();let _;if(u instanceof Float32Array)_=n.FLOAT;else if(u instanceof Uint16Array)if(c.isFloat16BufferAttribute)if(t)_=n.HALF_FLOAT;else throw new Error("THREE.WebGLAttributes: Usage of Float16BufferAttribute requires WebGL2.");else _=n.UNSIGNED_SHORT;else if(u instanceof Int16Array)_=n.SHORT;else if(u instanceof Uint32Array)_=n.UNSIGNED_INT;else if(u instanceof Int32Array)_=n.INT;else if(u instanceof Int8Array)_=n.BYTE;else if(u instanceof Uint8Array)_=n.UNSIGNED_BYTE;else if(u instanceof Uint8ClampedArray)_=n.UNSIGNED_BYTE;else throw new Error("THREE.WebGLAttributes: Unsupported buffer data format: "+u);return{buffer:g,type:_,bytesPerElement:u.BYTES_PER_ELEMENT,version:c.version,size:d}}function r(c,h,u){let f=h.array,d=h._updateRange,g=h.updateRanges;if(n.bindBuffer(u,c),d.count===-1&&g.length===0&&n.bufferSubData(u,0,f),g.length!==0){for(let _=0,m=g.length;_<m;_++){let p=g[_];t?n.bufferSubData(u,p.start*f.BYTES_PER_ELEMENT,f,p.start,p.count):n.bufferSubData(u,p.start*f.BYTES_PER_ELEMENT,f.subarray(p.start,p.start+p.count))}h.clearUpdateRanges()}d.count!==-1&&(t?n.bufferSubData(u,d.offset*f.BYTES_PER_ELEMENT,f,d.offset,d.count):n.bufferSubData(u,d.offset*f.BYTES_PER_ELEMENT,f.subarray(d.offset,d.offset+d.count)),d.count=-1),h.onUploadCallback()}function o(c){return c.isInterleavedBufferAttribute&&(c=c.data),i.get(c)}function a(c){c.isInterleavedBufferAttribute&&(c=c.data);let h=i.get(c);h&&(n.deleteBuffer(h.buffer),i.delete(c))}function l(c,h){if(c.isGLBufferAttribute){let f=i.get(c);(!f||f.version<c.version)&&i.set(c,{buffer:c.buffer,type:c.type,bytesPerElement:c.elementSize,version:c.version});return}c.isInterleavedBufferAttribute&&(c=c.data);let u=i.get(c);if(u===void 0)i.set(c,s(c,h));else if(u.version<c.version){if(u.size!==c.array.byteLength)throw new Error("THREE.WebGLAttributes: The size of the buffer attribute's array buffer does not match the original size. Resizing buffer attributes is not supported.");r(u.buffer,c,h),u.version=c.version}}return{get:o,remove:a,update:l}}var Cc=class n extends Di{constructor(e=1,t=1,i=1,s=1){super(),this.type="PlaneGeometry",this.parameters={width:e,height:t,widthSegments:i,heightSegments:s};let r=e/2,o=t/2,a=Math.floor(i),l=Math.floor(s),c=a+1,h=l+1,u=e/a,f=t/l,d=[],g=[],_=[],m=[];for(let p=0;p<h;p++){let E=p*f-o;for(let x=0;x<c;x++){let b=x*u-r;g.push(b,-E,0),_.push(0,0,1),m.push(x/a),m.push(1-p/l)}}for(let p=0;p<l;p++)for(let E=0;E<a;E++){let x=E+c*p,b=E+c*(p+1),P=E+1+c*(p+1),A=E+1+c*p;d.push(x,b,A),d.push(b,P,A)}this.setIndex(d),this.setAttribute("position",new Dn(g,3)),this.setAttribute("normal",new Dn(_,3)),this.setAttribute("uv",new Dn(m,2))}copy(e){return super.copy(e),this.parameters=Object.assign({},e.parameters),this}static fromJSON(e){return new n(e.width,e.height,e.widthSegments,e.heightSegments)}},Jv=`#ifdef USE_ALPHAHASH
	if ( diffuseColor.a < getAlphaHashThreshold( vPosition ) ) discard;
#endif`,$v=`#ifdef USE_ALPHAHASH
	const float ALPHA_HASH_SCALE = 0.05;
	float hash2D( vec2 value ) {
		return fract( 1.0e4 * sin( 17.0 * value.x + 0.1 * value.y ) * ( 0.1 + abs( sin( 13.0 * value.y + value.x ) ) ) );
	}
	float hash3D( vec3 value ) {
		return hash2D( vec2( hash2D( value.xy ), value.z ) );
	}
	float getAlphaHashThreshold( vec3 position ) {
		float maxDeriv = max(
			length( dFdx( position.xyz ) ),
			length( dFdy( position.xyz ) )
		);
		float pixScale = 1.0 / ( ALPHA_HASH_SCALE * maxDeriv );
		vec2 pixScales = vec2(
			exp2( floor( log2( pixScale ) ) ),
			exp2( ceil( log2( pixScale ) ) )
		);
		vec2 alpha = vec2(
			hash3D( floor( pixScales.x * position.xyz ) ),
			hash3D( floor( pixScales.y * position.xyz ) )
		);
		float lerpFactor = fract( log2( pixScale ) );
		float x = ( 1.0 - lerpFactor ) * alpha.x + lerpFactor * alpha.y;
		float a = min( lerpFactor, 1.0 - lerpFactor );
		vec3 cases = vec3(
			x * x / ( 2.0 * a * ( 1.0 - a ) ),
			( x - 0.5 * a ) / ( 1.0 - a ),
			1.0 - ( ( 1.0 - x ) * ( 1.0 - x ) / ( 2.0 * a * ( 1.0 - a ) ) )
		);
		float threshold = ( x < ( 1.0 - a ) )
			? ( ( x < a ) ? cases.x : cases.y )
			: cases.z;
		return clamp( threshold , 1.0e-6, 1.0 );
	}
#endif`,Kv=`#ifdef USE_ALPHAMAP
	diffuseColor.a *= texture2D( alphaMap, vAlphaMapUv ).g;
#endif`,jv=`#ifdef USE_ALPHAMAP
	uniform sampler2D alphaMap;
#endif`,Qv=`#ifdef USE_ALPHATEST
	if ( diffuseColor.a < alphaTest ) discard;
#endif`,e1=`#ifdef USE_ALPHATEST
	uniform float alphaTest;
#endif`,t1=`#ifdef USE_AOMAP
	float ambientOcclusion = ( texture2D( aoMap, vAoMapUv ).r - 1.0 ) * aoMapIntensity + 1.0;
	reflectedLight.indirectDiffuse *= ambientOcclusion;
	#if defined( USE_CLEARCOAT ) 
		clearcoatSpecularIndirect *= ambientOcclusion;
	#endif
	#if defined( USE_SHEEN ) 
		sheenSpecularIndirect *= ambientOcclusion;
	#endif
	#if defined( USE_ENVMAP ) && defined( STANDARD )
		float dotNV = saturate( dot( geometryNormal, geometryViewDir ) );
		reflectedLight.indirectSpecular *= computeSpecularOcclusion( dotNV, ambientOcclusion, material.roughness );
	#endif
#endif`,n1=`#ifdef USE_AOMAP
	uniform sampler2D aoMap;
	uniform float aoMapIntensity;
#endif`,i1=`#ifdef USE_BATCHING
	attribute float batchId;
	uniform highp sampler2D batchingTexture;
	mat4 getBatchingMatrix( const in float i ) {
		int size = textureSize( batchingTexture, 0 ).x;
		int j = int( i ) * 4;
		int x = j % size;
		int y = j / size;
		vec4 v1 = texelFetch( batchingTexture, ivec2( x, y ), 0 );
		vec4 v2 = texelFetch( batchingTexture, ivec2( x + 1, y ), 0 );
		vec4 v3 = texelFetch( batchingTexture, ivec2( x + 2, y ), 0 );
		vec4 v4 = texelFetch( batchingTexture, ivec2( x + 3, y ), 0 );
		return mat4( v1, v2, v3, v4 );
	}
#endif`,s1=`#ifdef USE_BATCHING
	mat4 batchingMatrix = getBatchingMatrix( batchId );
#endif`,r1=`vec3 transformed = vec3( position );
#ifdef USE_ALPHAHASH
	vPosition = vec3( position );
#endif`,o1=`vec3 objectNormal = vec3( normal );
#ifdef USE_TANGENT
	vec3 objectTangent = vec3( tangent.xyz );
#endif`,a1=`float G_BlinnPhong_Implicit( ) {
	return 0.25;
}
float D_BlinnPhong( const in float shininess, const in float dotNH ) {
	return RECIPROCAL_PI * ( shininess * 0.5 + 1.0 ) * pow( dotNH, shininess );
}
vec3 BRDF_BlinnPhong( const in vec3 lightDir, const in vec3 viewDir, const in vec3 normal, const in vec3 specularColor, const in float shininess ) {
	vec3 halfDir = normalize( lightDir + viewDir );
	float dotNH = saturate( dot( normal, halfDir ) );
	float dotVH = saturate( dot( viewDir, halfDir ) );
	vec3 F = F_Schlick( specularColor, 1.0, dotVH );
	float G = G_BlinnPhong_Implicit( );
	float D = D_BlinnPhong( shininess, dotNH );
	return F * ( G * D );
} // validated`,l1=`#ifdef USE_IRIDESCENCE
	const mat3 XYZ_TO_REC709 = mat3(
		 3.2404542, -0.9692660,  0.0556434,
		-1.5371385,  1.8760108, -0.2040259,
		-0.4985314,  0.0415560,  1.0572252
	);
	vec3 Fresnel0ToIor( vec3 fresnel0 ) {
		vec3 sqrtF0 = sqrt( fresnel0 );
		return ( vec3( 1.0 ) + sqrtF0 ) / ( vec3( 1.0 ) - sqrtF0 );
	}
	vec3 IorToFresnel0( vec3 transmittedIor, float incidentIor ) {
		return pow2( ( transmittedIor - vec3( incidentIor ) ) / ( transmittedIor + vec3( incidentIor ) ) );
	}
	float IorToFresnel0( float transmittedIor, float incidentIor ) {
		return pow2( ( transmittedIor - incidentIor ) / ( transmittedIor + incidentIor ));
	}
	vec3 evalSensitivity( float OPD, vec3 shift ) {
		float phase = 2.0 * PI * OPD * 1.0e-9;
		vec3 val = vec3( 5.4856e-13, 4.4201e-13, 5.2481e-13 );
		vec3 pos = vec3( 1.6810e+06, 1.7953e+06, 2.2084e+06 );
		vec3 var = vec3( 4.3278e+09, 9.3046e+09, 6.6121e+09 );
		vec3 xyz = val * sqrt( 2.0 * PI * var ) * cos( pos * phase + shift ) * exp( - pow2( phase ) * var );
		xyz.x += 9.7470e-14 * sqrt( 2.0 * PI * 4.5282e+09 ) * cos( 2.2399e+06 * phase + shift[ 0 ] ) * exp( - 4.5282e+09 * pow2( phase ) );
		xyz /= 1.0685e-7;
		vec3 rgb = XYZ_TO_REC709 * xyz;
		return rgb;
	}
	vec3 evalIridescence( float outsideIOR, float eta2, float cosTheta1, float thinFilmThickness, vec3 baseF0 ) {
		vec3 I;
		float iridescenceIOR = mix( outsideIOR, eta2, smoothstep( 0.0, 0.03, thinFilmThickness ) );
		float sinTheta2Sq = pow2( outsideIOR / iridescenceIOR ) * ( 1.0 - pow2( cosTheta1 ) );
		float cosTheta2Sq = 1.0 - sinTheta2Sq;
		if ( cosTheta2Sq < 0.0 ) {
			return vec3( 1.0 );
		}
		float cosTheta2 = sqrt( cosTheta2Sq );
		float R0 = IorToFresnel0( iridescenceIOR, outsideIOR );
		float R12 = F_Schlick( R0, 1.0, cosTheta1 );
		float T121 = 1.0 - R12;
		float phi12 = 0.0;
		if ( iridescenceIOR < outsideIOR ) phi12 = PI;
		float phi21 = PI - phi12;
		vec3 baseIOR = Fresnel0ToIor( clamp( baseF0, 0.0, 0.9999 ) );		vec3 R1 = IorToFresnel0( baseIOR, iridescenceIOR );
		vec3 R23 = F_Schlick( R1, 1.0, cosTheta2 );
		vec3 phi23 = vec3( 0.0 );
		if ( baseIOR[ 0 ] < iridescenceIOR ) phi23[ 0 ] = PI;
		if ( baseIOR[ 1 ] < iridescenceIOR ) phi23[ 1 ] = PI;
		if ( baseIOR[ 2 ] < iridescenceIOR ) phi23[ 2 ] = PI;
		float OPD = 2.0 * iridescenceIOR * thinFilmThickness * cosTheta2;
		vec3 phi = vec3( phi21 ) + phi23;
		vec3 R123 = clamp( R12 * R23, 1e-5, 0.9999 );
		vec3 r123 = sqrt( R123 );
		vec3 Rs = pow2( T121 ) * R23 / ( vec3( 1.0 ) - R123 );
		vec3 C0 = R12 + Rs;
		I = C0;
		vec3 Cm = Rs - T121;
		for ( int m = 1; m <= 2; ++ m ) {
			Cm *= r123;
			vec3 Sm = 2.0 * evalSensitivity( float( m ) * OPD, float( m ) * phi );
			I += Cm * Sm;
		}
		return max( I, vec3( 0.0 ) );
	}
#endif`,c1=`#ifdef USE_BUMPMAP
	uniform sampler2D bumpMap;
	uniform float bumpScale;
	vec2 dHdxy_fwd() {
		vec2 dSTdx = dFdx( vBumpMapUv );
		vec2 dSTdy = dFdy( vBumpMapUv );
		float Hll = bumpScale * texture2D( bumpMap, vBumpMapUv ).x;
		float dBx = bumpScale * texture2D( bumpMap, vBumpMapUv + dSTdx ).x - Hll;
		float dBy = bumpScale * texture2D( bumpMap, vBumpMapUv + dSTdy ).x - Hll;
		return vec2( dBx, dBy );
	}
	vec3 perturbNormalArb( vec3 surf_pos, vec3 surf_norm, vec2 dHdxy, float faceDirection ) {
		vec3 vSigmaX = normalize( dFdx( surf_pos.xyz ) );
		vec3 vSigmaY = normalize( dFdy( surf_pos.xyz ) );
		vec3 vN = surf_norm;
		vec3 R1 = cross( vSigmaY, vN );
		vec3 R2 = cross( vN, vSigmaX );
		float fDet = dot( vSigmaX, R1 ) * faceDirection;
		vec3 vGrad = sign( fDet ) * ( dHdxy.x * R1 + dHdxy.y * R2 );
		return normalize( abs( fDet ) * surf_norm - vGrad );
	}
#endif`,h1=`#if NUM_CLIPPING_PLANES > 0
	vec4 plane;
	#pragma unroll_loop_start
	for ( int i = 0; i < UNION_CLIPPING_PLANES; i ++ ) {
		plane = clippingPlanes[ i ];
		if ( dot( vClipPosition, plane.xyz ) > plane.w ) discard;
	}
	#pragma unroll_loop_end
	#if UNION_CLIPPING_PLANES < NUM_CLIPPING_PLANES
		bool clipped = true;
		#pragma unroll_loop_start
		for ( int i = UNION_CLIPPING_PLANES; i < NUM_CLIPPING_PLANES; i ++ ) {
			plane = clippingPlanes[ i ];
			clipped = ( dot( vClipPosition, plane.xyz ) > plane.w ) && clipped;
		}
		#pragma unroll_loop_end
		if ( clipped ) discard;
	#endif
#endif`,u1=`#if NUM_CLIPPING_PLANES > 0
	varying vec3 vClipPosition;
	uniform vec4 clippingPlanes[ NUM_CLIPPING_PLANES ];
#endif`,f1=`#if NUM_CLIPPING_PLANES > 0
	varying vec3 vClipPosition;
#endif`,d1=`#if NUM_CLIPPING_PLANES > 0
	vClipPosition = - mvPosition.xyz;
#endif`,p1=`#if defined( USE_COLOR_ALPHA )
	diffuseColor *= vColor;
#elif defined( USE_COLOR )
	diffuseColor.rgb *= vColor;
#endif`,m1=`#if defined( USE_COLOR_ALPHA )
	varying vec4 vColor;
#elif defined( USE_COLOR )
	varying vec3 vColor;
#endif`,g1=`#if defined( USE_COLOR_ALPHA )
	varying vec4 vColor;
#elif defined( USE_COLOR ) || defined( USE_INSTANCING_COLOR )
	varying vec3 vColor;
#endif`,_1=`#if defined( USE_COLOR_ALPHA )
	vColor = vec4( 1.0 );
#elif defined( USE_COLOR ) || defined( USE_INSTANCING_COLOR )
	vColor = vec3( 1.0 );
#endif
#ifdef USE_COLOR
	vColor *= color;
#endif
#ifdef USE_INSTANCING_COLOR
	vColor.xyz *= instanceColor.xyz;
#endif`,y1=`#define PI 3.141592653589793
#define PI2 6.283185307179586
#define PI_HALF 1.5707963267948966
#define RECIPROCAL_PI 0.3183098861837907
#define RECIPROCAL_PI2 0.15915494309189535
#define EPSILON 1e-6
#ifndef saturate
#define saturate( a ) clamp( a, 0.0, 1.0 )
#endif
#define whiteComplement( a ) ( 1.0 - saturate( a ) )
float pow2( const in float x ) { return x*x; }
vec3 pow2( const in vec3 x ) { return x*x; }
float pow3( const in float x ) { return x*x*x; }
float pow4( const in float x ) { float x2 = x*x; return x2*x2; }
float max3( const in vec3 v ) { return max( max( v.x, v.y ), v.z ); }
float average( const in vec3 v ) { return dot( v, vec3( 0.3333333 ) ); }
highp float rand( const in vec2 uv ) {
	const highp float a = 12.9898, b = 78.233, c = 43758.5453;
	highp float dt = dot( uv.xy, vec2( a,b ) ), sn = mod( dt, PI );
	return fract( sin( sn ) * c );
}
#ifdef HIGH_PRECISION
	float precisionSafeLength( vec3 v ) { return length( v ); }
#else
	float precisionSafeLength( vec3 v ) {
		float maxComponent = max3( abs( v ) );
		return length( v / maxComponent ) * maxComponent;
	}
#endif
struct IncidentLight {
	vec3 color;
	vec3 direction;
	bool visible;
};
struct ReflectedLight {
	vec3 directDiffuse;
	vec3 directSpecular;
	vec3 indirectDiffuse;
	vec3 indirectSpecular;
};
#ifdef USE_ALPHAHASH
	varying vec3 vPosition;
#endif
vec3 transformDirection( in vec3 dir, in mat4 matrix ) {
	return normalize( ( matrix * vec4( dir, 0.0 ) ).xyz );
}
vec3 inverseTransformDirection( in vec3 dir, in mat4 matrix ) {
	return normalize( ( vec4( dir, 0.0 ) * matrix ).xyz );
}
mat3 transposeMat3( const in mat3 m ) {
	mat3 tmp;
	tmp[ 0 ] = vec3( m[ 0 ].x, m[ 1 ].x, m[ 2 ].x );
	tmp[ 1 ] = vec3( m[ 0 ].y, m[ 1 ].y, m[ 2 ].y );
	tmp[ 2 ] = vec3( m[ 0 ].z, m[ 1 ].z, m[ 2 ].z );
	return tmp;
}
float luminance( const in vec3 rgb ) {
	const vec3 weights = vec3( 0.2126729, 0.7151522, 0.0721750 );
	return dot( weights, rgb );
}
bool isPerspectiveMatrix( mat4 m ) {
	return m[ 2 ][ 3 ] == - 1.0;
}
vec2 equirectUv( in vec3 dir ) {
	float u = atan( dir.z, dir.x ) * RECIPROCAL_PI2 + 0.5;
	float v = asin( clamp( dir.y, - 1.0, 1.0 ) ) * RECIPROCAL_PI + 0.5;
	return vec2( u, v );
}
vec3 BRDF_Lambert( const in vec3 diffuseColor ) {
	return RECIPROCAL_PI * diffuseColor;
}
vec3 F_Schlick( const in vec3 f0, const in float f90, const in float dotVH ) {
	float fresnel = exp2( ( - 5.55473 * dotVH - 6.98316 ) * dotVH );
	return f0 * ( 1.0 - fresnel ) + ( f90 * fresnel );
}
float F_Schlick( const in float f0, const in float f90, const in float dotVH ) {
	float fresnel = exp2( ( - 5.55473 * dotVH - 6.98316 ) * dotVH );
	return f0 * ( 1.0 - fresnel ) + ( f90 * fresnel );
} // validated`,x1=`#ifdef ENVMAP_TYPE_CUBE_UV
	#define cubeUV_minMipLevel 4.0
	#define cubeUV_minTileSize 16.0
	float getFace( vec3 direction ) {
		vec3 absDirection = abs( direction );
		float face = - 1.0;
		if ( absDirection.x > absDirection.z ) {
			if ( absDirection.x > absDirection.y )
				face = direction.x > 0.0 ? 0.0 : 3.0;
			else
				face = direction.y > 0.0 ? 1.0 : 4.0;
		} else {
			if ( absDirection.z > absDirection.y )
				face = direction.z > 0.0 ? 2.0 : 5.0;
			else
				face = direction.y > 0.0 ? 1.0 : 4.0;
		}
		return face;
	}
	vec2 getUV( vec3 direction, float face ) {
		vec2 uv;
		if ( face == 0.0 ) {
			uv = vec2( direction.z, direction.y ) / abs( direction.x );
		} else if ( face == 1.0 ) {
			uv = vec2( - direction.x, - direction.z ) / abs( direction.y );
		} else if ( face == 2.0 ) {
			uv = vec2( - direction.x, direction.y ) / abs( direction.z );
		} else if ( face == 3.0 ) {
			uv = vec2( - direction.z, direction.y ) / abs( direction.x );
		} else if ( face == 4.0 ) {
			uv = vec2( - direction.x, direction.z ) / abs( direction.y );
		} else {
			uv = vec2( direction.x, direction.y ) / abs( direction.z );
		}
		return 0.5 * ( uv + 1.0 );
	}
	vec3 bilinearCubeUV( sampler2D envMap, vec3 direction, float mipInt ) {
		float face = getFace( direction );
		float filterInt = max( cubeUV_minMipLevel - mipInt, 0.0 );
		mipInt = max( mipInt, cubeUV_minMipLevel );
		float faceSize = exp2( mipInt );
		highp vec2 uv = getUV( direction, face ) * ( faceSize - 2.0 ) + 1.0;
		if ( face > 2.0 ) {
			uv.y += faceSize;
			face -= 3.0;
		}
		uv.x += face * faceSize;
		uv.x += filterInt * 3.0 * cubeUV_minTileSize;
		uv.y += 4.0 * ( exp2( CUBEUV_MAX_MIP ) - faceSize );
		uv.x *= CUBEUV_TEXEL_WIDTH;
		uv.y *= CUBEUV_TEXEL_HEIGHT;
		#ifdef texture2DGradEXT
			return texture2DGradEXT( envMap, uv, vec2( 0.0 ), vec2( 0.0 ) ).rgb;
		#else
			return texture2D( envMap, uv ).rgb;
		#endif
	}
	#define cubeUV_r0 1.0
	#define cubeUV_m0 - 2.0
	#define cubeUV_r1 0.8
	#define cubeUV_m1 - 1.0
	#define cubeUV_r4 0.4
	#define cubeUV_m4 2.0
	#define cubeUV_r5 0.305
	#define cubeUV_m5 3.0
	#define cubeUV_r6 0.21
	#define cubeUV_m6 4.0
	float roughnessToMip( float roughness ) {
		float mip = 0.0;
		if ( roughness >= cubeUV_r1 ) {
			mip = ( cubeUV_r0 - roughness ) * ( cubeUV_m1 - cubeUV_m0 ) / ( cubeUV_r0 - cubeUV_r1 ) + cubeUV_m0;
		} else if ( roughness >= cubeUV_r4 ) {
			mip = ( cubeUV_r1 - roughness ) * ( cubeUV_m4 - cubeUV_m1 ) / ( cubeUV_r1 - cubeUV_r4 ) + cubeUV_m1;
		} else if ( roughness >= cubeUV_r5 ) {
			mip = ( cubeUV_r4 - roughness ) * ( cubeUV_m5 - cubeUV_m4 ) / ( cubeUV_r4 - cubeUV_r5 ) + cubeUV_m4;
		} else if ( roughness >= cubeUV_r6 ) {
			mip = ( cubeUV_r5 - roughness ) * ( cubeUV_m6 - cubeUV_m5 ) / ( cubeUV_r5 - cubeUV_r6 ) + cubeUV_m5;
		} else {
			mip = - 2.0 * log2( 1.16 * roughness );		}
		return mip;
	}
	vec4 textureCubeUV( sampler2D envMap, vec3 sampleDir, float roughness ) {
		float mip = clamp( roughnessToMip( roughness ), cubeUV_m0, CUBEUV_MAX_MIP );
		float mipF = fract( mip );
		float mipInt = floor( mip );
		vec3 color0 = bilinearCubeUV( envMap, sampleDir, mipInt );
		if ( mipF == 0.0 ) {
			return vec4( color0, 1.0 );
		} else {
			vec3 color1 = bilinearCubeUV( envMap, sampleDir, mipInt + 1.0 );
			return vec4( mix( color0, color1, mipF ), 1.0 );
		}
	}
#endif`,v1=`vec3 transformedNormal = objectNormal;
#ifdef USE_TANGENT
	vec3 transformedTangent = objectTangent;
#endif
#ifdef USE_BATCHING
	mat3 bm = mat3( batchingMatrix );
	transformedNormal /= vec3( dot( bm[ 0 ], bm[ 0 ] ), dot( bm[ 1 ], bm[ 1 ] ), dot( bm[ 2 ], bm[ 2 ] ) );
	transformedNormal = bm * transformedNormal;
	#ifdef USE_TANGENT
		transformedTangent = bm * transformedTangent;
	#endif
#endif
#ifdef USE_INSTANCING
	mat3 im = mat3( instanceMatrix );
	transformedNormal /= vec3( dot( im[ 0 ], im[ 0 ] ), dot( im[ 1 ], im[ 1 ] ), dot( im[ 2 ], im[ 2 ] ) );
	transformedNormal = im * transformedNormal;
	#ifdef USE_TANGENT
		transformedTangent = im * transformedTangent;
	#endif
#endif
transformedNormal = normalMatrix * transformedNormal;
#ifdef FLIP_SIDED
	transformedNormal = - transformedNormal;
#endif
#ifdef USE_TANGENT
	transformedTangent = ( modelViewMatrix * vec4( transformedTangent, 0.0 ) ).xyz;
	#ifdef FLIP_SIDED
		transformedTangent = - transformedTangent;
	#endif
#endif`,M1=`#ifdef USE_DISPLACEMENTMAP
	uniform sampler2D displacementMap;
	uniform float displacementScale;
	uniform float displacementBias;
#endif`,S1=`#ifdef USE_DISPLACEMENTMAP
	transformed += normalize( objectNormal ) * ( texture2D( displacementMap, vDisplacementMapUv ).x * displacementScale + displacementBias );
#endif`,w1=`#ifdef USE_EMISSIVEMAP
	vec4 emissiveColor = texture2D( emissiveMap, vEmissiveMapUv );
	totalEmissiveRadiance *= emissiveColor.rgb;
#endif`,E1=`#ifdef USE_EMISSIVEMAP
	uniform sampler2D emissiveMap;
#endif`,b1="gl_FragColor = linearToOutputTexel( gl_FragColor );",T1=`
const mat3 LINEAR_SRGB_TO_LINEAR_DISPLAY_P3 = mat3(
	vec3( 0.8224621, 0.177538, 0.0 ),
	vec3( 0.0331941, 0.9668058, 0.0 ),
	vec3( 0.0170827, 0.0723974, 0.9105199 )
);
const mat3 LINEAR_DISPLAY_P3_TO_LINEAR_SRGB = mat3(
	vec3( 1.2249401, - 0.2249404, 0.0 ),
	vec3( - 0.0420569, 1.0420571, 0.0 ),
	vec3( - 0.0196376, - 0.0786361, 1.0982735 )
);
vec4 LinearSRGBToLinearDisplayP3( in vec4 value ) {
	return vec4( value.rgb * LINEAR_SRGB_TO_LINEAR_DISPLAY_P3, value.a );
}
vec4 LinearDisplayP3ToLinearSRGB( in vec4 value ) {
	return vec4( value.rgb * LINEAR_DISPLAY_P3_TO_LINEAR_SRGB, value.a );
}
vec4 LinearTransferOETF( in vec4 value ) {
	return value;
}
vec4 sRGBTransferOETF( in vec4 value ) {
	return vec4( mix( pow( value.rgb, vec3( 0.41666 ) ) * 1.055 - vec3( 0.055 ), value.rgb * 12.92, vec3( lessThanEqual( value.rgb, vec3( 0.0031308 ) ) ) ), value.a );
}
vec4 LinearToLinear( in vec4 value ) {
	return value;
}
vec4 LinearTosRGB( in vec4 value ) {
	return sRGBTransferOETF( value );
}`,A1=`#ifdef USE_ENVMAP
	#ifdef ENV_WORLDPOS
		vec3 cameraToFrag;
		if ( isOrthographic ) {
			cameraToFrag = normalize( vec3( - viewMatrix[ 0 ][ 2 ], - viewMatrix[ 1 ][ 2 ], - viewMatrix[ 2 ][ 2 ] ) );
		} else {
			cameraToFrag = normalize( vWorldPosition - cameraPosition );
		}
		vec3 worldNormal = inverseTransformDirection( normal, viewMatrix );
		#ifdef ENVMAP_MODE_REFLECTION
			vec3 reflectVec = reflect( cameraToFrag, worldNormal );
		#else
			vec3 reflectVec = refract( cameraToFrag, worldNormal, refractionRatio );
		#endif
	#else
		vec3 reflectVec = vReflect;
	#endif
	#ifdef ENVMAP_TYPE_CUBE
		vec4 envColor = textureCube( envMap, vec3( flipEnvMap * reflectVec.x, reflectVec.yz ) );
	#else
		vec4 envColor = vec4( 0.0 );
	#endif
	#ifdef ENVMAP_BLENDING_MULTIPLY
		outgoingLight = mix( outgoingLight, outgoingLight * envColor.xyz, specularStrength * reflectivity );
	#elif defined( ENVMAP_BLENDING_MIX )
		outgoingLight = mix( outgoingLight, envColor.xyz, specularStrength * reflectivity );
	#elif defined( ENVMAP_BLENDING_ADD )
		outgoingLight += envColor.xyz * specularStrength * reflectivity;
	#endif
#endif`,C1=`#ifdef USE_ENVMAP
	uniform float envMapIntensity;
	uniform float flipEnvMap;
	#ifdef ENVMAP_TYPE_CUBE
		uniform samplerCube envMap;
	#else
		uniform sampler2D envMap;
	#endif
	
#endif`,R1=`#ifdef USE_ENVMAP
	uniform float reflectivity;
	#if defined( USE_BUMPMAP ) || defined( USE_NORMALMAP ) || defined( PHONG ) || defined( LAMBERT )
		#define ENV_WORLDPOS
	#endif
	#ifdef ENV_WORLDPOS
		varying vec3 vWorldPosition;
		uniform float refractionRatio;
	#else
		varying vec3 vReflect;
	#endif
#endif`,P1=`#ifdef USE_ENVMAP
	#if defined( USE_BUMPMAP ) || defined( USE_NORMALMAP ) || defined( PHONG ) || defined( LAMBERT )
		#define ENV_WORLDPOS
	#endif
	#ifdef ENV_WORLDPOS
		
		varying vec3 vWorldPosition;
	#else
		varying vec3 vReflect;
		uniform float refractionRatio;
	#endif
#endif`,L1=`#ifdef USE_ENVMAP
	#ifdef ENV_WORLDPOS
		vWorldPosition = worldPosition.xyz;
	#else
		vec3 cameraToVertex;
		if ( isOrthographic ) {
			cameraToVertex = normalize( vec3( - viewMatrix[ 0 ][ 2 ], - viewMatrix[ 1 ][ 2 ], - viewMatrix[ 2 ][ 2 ] ) );
		} else {
			cameraToVertex = normalize( worldPosition.xyz - cameraPosition );
		}
		vec3 worldNormal = inverseTransformDirection( transformedNormal, viewMatrix );
		#ifdef ENVMAP_MODE_REFLECTION
			vReflect = reflect( cameraToVertex, worldNormal );
		#else
			vReflect = refract( cameraToVertex, worldNormal, refractionRatio );
		#endif
	#endif
#endif`,I1=`#ifdef USE_FOG
	vFogDepth = - mvPosition.z;
#endif`,U1=`#ifdef USE_FOG
	varying float vFogDepth;
#endif`,N1=`#ifdef USE_FOG
	#ifdef FOG_EXP2
		float fogFactor = 1.0 - exp( - fogDensity * fogDensity * vFogDepth * vFogDepth );
	#else
		float fogFactor = smoothstep( fogNear, fogFar, vFogDepth );
	#endif
	gl_FragColor.rgb = mix( gl_FragColor.rgb, fogColor, fogFactor );
#endif`,D1=`#ifdef USE_FOG
	uniform vec3 fogColor;
	varying float vFogDepth;
	#ifdef FOG_EXP2
		uniform float fogDensity;
	#else
		uniform float fogNear;
		uniform float fogFar;
	#endif
#endif`,O1=`#ifdef USE_GRADIENTMAP
	uniform sampler2D gradientMap;
#endif
vec3 getGradientIrradiance( vec3 normal, vec3 lightDirection ) {
	float dotNL = dot( normal, lightDirection );
	vec2 coord = vec2( dotNL * 0.5 + 0.5, 0.0 );
	#ifdef USE_GRADIENTMAP
		return vec3( texture2D( gradientMap, coord ).r );
	#else
		vec2 fw = fwidth( coord ) * 0.5;
		return mix( vec3( 0.7 ), vec3( 1.0 ), smoothstep( 0.7 - fw.x, 0.7 + fw.x, coord.x ) );
	#endif
}`,B1=`#ifdef USE_LIGHTMAP
	vec4 lightMapTexel = texture2D( lightMap, vLightMapUv );
	vec3 lightMapIrradiance = lightMapTexel.rgb * lightMapIntensity;
	reflectedLight.indirectDiffuse += lightMapIrradiance;
#endif`,F1=`#ifdef USE_LIGHTMAP
	uniform sampler2D lightMap;
	uniform float lightMapIntensity;
#endif`,k1=`LambertMaterial material;
material.diffuseColor = diffuseColor.rgb;
material.specularStrength = specularStrength;`,z1=`varying vec3 vViewPosition;
struct LambertMaterial {
	vec3 diffuseColor;
	float specularStrength;
};
void RE_Direct_Lambert( const in IncidentLight directLight, const in vec3 geometryPosition, const in vec3 geometryNormal, const in vec3 geometryViewDir, const in vec3 geometryClearcoatNormal, const in LambertMaterial material, inout ReflectedLight reflectedLight ) {
	float dotNL = saturate( dot( geometryNormal, directLight.direction ) );
	vec3 irradiance = dotNL * directLight.color;
	reflectedLight.directDiffuse += irradiance * BRDF_Lambert( material.diffuseColor );
}
void RE_IndirectDiffuse_Lambert( const in vec3 irradiance, const in vec3 geometryPosition, const in vec3 geometryNormal, const in vec3 geometryViewDir, const in vec3 geometryClearcoatNormal, const in LambertMaterial material, inout ReflectedLight reflectedLight ) {
	reflectedLight.indirectDiffuse += irradiance * BRDF_Lambert( material.diffuseColor );
}
#define RE_Direct				RE_Direct_Lambert
#define RE_IndirectDiffuse		RE_IndirectDiffuse_Lambert`,V1=`uniform bool receiveShadow;
uniform vec3 ambientLightColor;
#if defined( USE_LIGHT_PROBES )
	uniform vec3 lightProbe[ 9 ];
#endif
vec3 shGetIrradianceAt( in vec3 normal, in vec3 shCoefficients[ 9 ] ) {
	float x = normal.x, y = normal.y, z = normal.z;
	vec3 result = shCoefficients[ 0 ] * 0.886227;
	result += shCoefficients[ 1 ] * 2.0 * 0.511664 * y;
	result += shCoefficients[ 2 ] * 2.0 * 0.511664 * z;
	result += shCoefficients[ 3 ] * 2.0 * 0.511664 * x;
	result += shCoefficients[ 4 ] * 2.0 * 0.429043 * x * y;
	result += shCoefficients[ 5 ] * 2.0 * 0.429043 * y * z;
	result += shCoefficients[ 6 ] * ( 0.743125 * z * z - 0.247708 );
	result += shCoefficients[ 7 ] * 2.0 * 0.429043 * x * z;
	result += shCoefficients[ 8 ] * 0.429043 * ( x * x - y * y );
	return result;
}
vec3 getLightProbeIrradiance( const in vec3 lightProbe[ 9 ], const in vec3 normal ) {
	vec3 worldNormal = inverseTransformDirection( normal, viewMatrix );
	vec3 irradiance = shGetIrradianceAt( worldNormal, lightProbe );
	return irradiance;
}
vec3 getAmbientLightIrradiance( const in vec3 ambientLightColor ) {
	vec3 irradiance = ambientLightColor;
	return irradiance;
}
float getDistanceAttenuation( const in float lightDistance, const in float cutoffDistance, const in float decayExponent ) {
	#if defined ( LEGACY_LIGHTS )
		if ( cutoffDistance > 0.0 && decayExponent > 0.0 ) {
			return pow( saturate( - lightDistance / cutoffDistance + 1.0 ), decayExponent );
		}
		return 1.0;
	#else
		float distanceFalloff = 1.0 / max( pow( lightDistance, decayExponent ), 0.01 );
		if ( cutoffDistance > 0.0 ) {
			distanceFalloff *= pow2( saturate( 1.0 - pow4( lightDistance / cutoffDistance ) ) );
		}
		return distanceFalloff;
	#endif
}
float getSpotAttenuation( const in float coneCosine, const in float penumbraCosine, const in float angleCosine ) {
	return smoothstep( coneCosine, penumbraCosine, angleCosine );
}
#if NUM_DIR_LIGHTS > 0
	struct DirectionalLight {
		vec3 direction;
		vec3 color;
	};
	uniform DirectionalLight directionalLights[ NUM_DIR_LIGHTS ];
	void getDirectionalLightInfo( const in DirectionalLight directionalLight, out IncidentLight light ) {
		light.color = directionalLight.color;
		light.direction = directionalLight.direction;
		light.visible = true;
	}
#endif
#if NUM_POINT_LIGHTS > 0
	struct PointLight {
		vec3 position;
		vec3 color;
		float distance;
		float decay;
	};
	uniform PointLight pointLights[ NUM_POINT_LIGHTS ];
	void getPointLightInfo( const in PointLight pointLight, const in vec3 geometryPosition, out IncidentLight light ) {
		vec3 lVector = pointLight.position - geometryPosition;
		light.direction = normalize( lVector );
		float lightDistance = length( lVector );
		light.color = pointLight.color;
		light.color *= getDistanceAttenuation( lightDistance, pointLight.distance, pointLight.decay );
		light.visible = ( light.color != vec3( 0.0 ) );
	}
#endif
#if NUM_SPOT_LIGHTS > 0
	struct SpotLight {
		vec3 position;
		vec3 direction;
		vec3 color;
		float distance;
		float decay;
		float coneCos;
		float penumbraCos;
	};
	uniform SpotLight spotLights[ NUM_SPOT_LIGHTS ];
	void getSpotLightInfo( const in SpotLight spotLight, const in vec3 geometryPosition, out IncidentLight light ) {
		vec3 lVector = spotLight.position - geometryPosition;
		light.direction = normalize( lVector );
		float angleCos = dot( light.direction, spotLight.direction );
		float spotAttenuation = getSpotAttenuation( spotLight.coneCos, spotLight.penumbraCos, angleCos );
		if ( spotAttenuation > 0.0 ) {
			float lightDistance = length( lVector );
			light.color = spotLight.color * spotAttenuation;
			light.color *= getDistanceAttenuation( lightDistance, spotLight.distance, spotLight.decay );
			light.visible = ( light.color != vec3( 0.0 ) );
		} else {
			light.color = vec3( 0.0 );
			light.visible = false;
		}
	}
#endif
#if NUM_RECT_AREA_LIGHTS > 0
	struct RectAreaLight {
		vec3 color;
		vec3 position;
		vec3 halfWidth;
		vec3 halfHeight;
	};
	uniform sampler2D ltc_1;	uniform sampler2D ltc_2;
	uniform RectAreaLight rectAreaLights[ NUM_RECT_AREA_LIGHTS ];
#endif
#if NUM_HEMI_LIGHTS > 0
	struct HemisphereLight {
		vec3 direction;
		vec3 skyColor;
		vec3 groundColor;
	};
	uniform HemisphereLight hemisphereLights[ NUM_HEMI_LIGHTS ];
	vec3 getHemisphereLightIrradiance( const in HemisphereLight hemiLight, const in vec3 normal ) {
		float dotNL = dot( normal, hemiLight.direction );
		float hemiDiffuseWeight = 0.5 * dotNL + 0.5;
		vec3 irradiance = mix( hemiLight.groundColor, hemiLight.skyColor, hemiDiffuseWeight );
		return irradiance;
	}
#endif`,H1=`#ifdef USE_ENVMAP
	vec3 getIBLIrradiance( const in vec3 normal ) {
		#ifdef ENVMAP_TYPE_CUBE_UV
			vec3 worldNormal = inverseTransformDirection( normal, viewMatrix );
			vec4 envMapColor = textureCubeUV( envMap, worldNormal, 1.0 );
			return PI * envMapColor.rgb * envMapIntensity;
		#else
			return vec3( 0.0 );
		#endif
	}
	vec3 getIBLRadiance( const in vec3 viewDir, const in vec3 normal, const in float roughness ) {
		#ifdef ENVMAP_TYPE_CUBE_UV
			vec3 reflectVec = reflect( - viewDir, normal );
			reflectVec = normalize( mix( reflectVec, normal, roughness * roughness) );
			reflectVec = inverseTransformDirection( reflectVec, viewMatrix );
			vec4 envMapColor = textureCubeUV( envMap, reflectVec, roughness );
			return envMapColor.rgb * envMapIntensity;
		#else
			return vec3( 0.0 );
		#endif
	}
	#ifdef USE_ANISOTROPY
		vec3 getIBLAnisotropyRadiance( const in vec3 viewDir, const in vec3 normal, const in float roughness, const in vec3 bitangent, const in float anisotropy ) {
			#ifdef ENVMAP_TYPE_CUBE_UV
				vec3 bentNormal = cross( bitangent, viewDir );
				bentNormal = normalize( cross( bentNormal, bitangent ) );
				bentNormal = normalize( mix( bentNormal, normal, pow2( pow2( 1.0 - anisotropy * ( 1.0 - roughness ) ) ) ) );
				return getIBLRadiance( viewDir, bentNormal, roughness );
			#else
				return vec3( 0.0 );
			#endif
		}
	#endif
#endif`,G1=`ToonMaterial material;
material.diffuseColor = diffuseColor.rgb;`,W1=`varying vec3 vViewPosition;
struct ToonMaterial {
	vec3 diffuseColor;
};
void RE_Direct_Toon( const in IncidentLight directLight, const in vec3 geometryPosition, const in vec3 geometryNormal, const in vec3 geometryViewDir, const in vec3 geometryClearcoatNormal, const in ToonMaterial material, inout ReflectedLight reflectedLight ) {
	vec3 irradiance = getGradientIrradiance( geometryNormal, directLight.direction ) * directLight.color;
	reflectedLight.directDiffuse += irradiance * BRDF_Lambert( material.diffuseColor );
}
void RE_IndirectDiffuse_Toon( const in vec3 irradiance, const in vec3 geometryPosition, const in vec3 geometryNormal, const in vec3 geometryViewDir, const in vec3 geometryClearcoatNormal, const in ToonMaterial material, inout ReflectedLight reflectedLight ) {
	reflectedLight.indirectDiffuse += irradiance * BRDF_Lambert( material.diffuseColor );
}
#define RE_Direct				RE_Direct_Toon
#define RE_IndirectDiffuse		RE_IndirectDiffuse_Toon`,q1=`BlinnPhongMaterial material;
material.diffuseColor = diffuseColor.rgb;
material.specularColor = specular;
material.specularShininess = shininess;
material.specularStrength = specularStrength;`,X1=`varying vec3 vViewPosition;
struct BlinnPhongMaterial {
	vec3 diffuseColor;
	vec3 specularColor;
	float specularShininess;
	float specularStrength;
};
void RE_Direct_BlinnPhong( const in IncidentLight directLight, const in vec3 geometryPosition, const in vec3 geometryNormal, const in vec3 geometryViewDir, const in vec3 geometryClearcoatNormal, const in BlinnPhongMaterial material, inout ReflectedLight reflectedLight ) {
	float dotNL = saturate( dot( geometryNormal, directLight.direction ) );
	vec3 irradiance = dotNL * directLight.color;
	reflectedLight.directDiffuse += irradiance * BRDF_Lambert( material.diffuseColor );
	reflectedLight.directSpecular += irradiance * BRDF_BlinnPhong( directLight.direction, geometryViewDir, geometryNormal, material.specularColor, material.specularShininess ) * material.specularStrength;
}
void RE_IndirectDiffuse_BlinnPhong( const in vec3 irradiance, const in vec3 geometryPosition, const in vec3 geometryNormal, const in vec3 geometryViewDir, const in vec3 geometryClearcoatNormal, const in BlinnPhongMaterial material, inout ReflectedLight reflectedLight ) {
	reflectedLight.indirectDiffuse += irradiance * BRDF_Lambert( material.diffuseColor );
}
#define RE_Direct				RE_Direct_BlinnPhong
#define RE_IndirectDiffuse		RE_IndirectDiffuse_BlinnPhong`,Y1=`PhysicalMaterial material;
material.diffuseColor = diffuseColor.rgb * ( 1.0 - metalnessFactor );
vec3 dxy = max( abs( dFdx( nonPerturbedNormal ) ), abs( dFdy( nonPerturbedNormal ) ) );
float geometryRoughness = max( max( dxy.x, dxy.y ), dxy.z );
material.roughness = max( roughnessFactor, 0.0525 );material.roughness += geometryRoughness;
material.roughness = min( material.roughness, 1.0 );
#ifdef IOR
	material.ior = ior;
	#ifdef USE_SPECULAR
		float specularIntensityFactor = specularIntensity;
		vec3 specularColorFactor = specularColor;
		#ifdef USE_SPECULAR_COLORMAP
			specularColorFactor *= texture2D( specularColorMap, vSpecularColorMapUv ).rgb;
		#endif
		#ifdef USE_SPECULAR_INTENSITYMAP
			specularIntensityFactor *= texture2D( specularIntensityMap, vSpecularIntensityMapUv ).a;
		#endif
		material.specularF90 = mix( specularIntensityFactor, 1.0, metalnessFactor );
	#else
		float specularIntensityFactor = 1.0;
		vec3 specularColorFactor = vec3( 1.0 );
		material.specularF90 = 1.0;
	#endif
	material.specularColor = mix( min( pow2( ( material.ior - 1.0 ) / ( material.ior + 1.0 ) ) * specularColorFactor, vec3( 1.0 ) ) * specularIntensityFactor, diffuseColor.rgb, metalnessFactor );
#else
	material.specularColor = mix( vec3( 0.04 ), diffuseColor.rgb, metalnessFactor );
	material.specularF90 = 1.0;
#endif
#ifdef USE_CLEARCOAT
	material.clearcoat = clearcoat;
	material.clearcoatRoughness = clearcoatRoughness;
	material.clearcoatF0 = vec3( 0.04 );
	material.clearcoatF90 = 1.0;
	#ifdef USE_CLEARCOATMAP
		material.clearcoat *= texture2D( clearcoatMap, vClearcoatMapUv ).x;
	#endif
	#ifdef USE_CLEARCOAT_ROUGHNESSMAP
		material.clearcoatRoughness *= texture2D( clearcoatRoughnessMap, vClearcoatRoughnessMapUv ).y;
	#endif
	material.clearcoat = saturate( material.clearcoat );	material.clearcoatRoughness = max( material.clearcoatRoughness, 0.0525 );
	material.clearcoatRoughness += geometryRoughness;
	material.clearcoatRoughness = min( material.clearcoatRoughness, 1.0 );
#endif
#ifdef USE_IRIDESCENCE
	material.iridescence = iridescence;
	material.iridescenceIOR = iridescenceIOR;
	#ifdef USE_IRIDESCENCEMAP
		material.iridescence *= texture2D( iridescenceMap, vIridescenceMapUv ).r;
	#endif
	#ifdef USE_IRIDESCENCE_THICKNESSMAP
		material.iridescenceThickness = (iridescenceThicknessMaximum - iridescenceThicknessMinimum) * texture2D( iridescenceThicknessMap, vIridescenceThicknessMapUv ).g + iridescenceThicknessMinimum;
	#else
		material.iridescenceThickness = iridescenceThicknessMaximum;
	#endif
#endif
#ifdef USE_SHEEN
	material.sheenColor = sheenColor;
	#ifdef USE_SHEEN_COLORMAP
		material.sheenColor *= texture2D( sheenColorMap, vSheenColorMapUv ).rgb;
	#endif
	material.sheenRoughness = clamp( sheenRoughness, 0.07, 1.0 );
	#ifdef USE_SHEEN_ROUGHNESSMAP
		material.sheenRoughness *= texture2D( sheenRoughnessMap, vSheenRoughnessMapUv ).a;
	#endif
#endif
#ifdef USE_ANISOTROPY
	#ifdef USE_ANISOTROPYMAP
		mat2 anisotropyMat = mat2( anisotropyVector.x, anisotropyVector.y, - anisotropyVector.y, anisotropyVector.x );
		vec3 anisotropyPolar = texture2D( anisotropyMap, vAnisotropyMapUv ).rgb;
		vec2 anisotropyV = anisotropyMat * normalize( 2.0 * anisotropyPolar.rg - vec2( 1.0 ) ) * anisotropyPolar.b;
	#else
		vec2 anisotropyV = anisotropyVector;
	#endif
	material.anisotropy = length( anisotropyV );
	if( material.anisotropy == 0.0 ) {
		anisotropyV = vec2( 1.0, 0.0 );
	} else {
		anisotropyV /= material.anisotropy;
		material.anisotropy = saturate( material.anisotropy );
	}
	material.alphaT = mix( pow2( material.roughness ), 1.0, pow2( material.anisotropy ) );
	material.anisotropyT = tbn[ 0 ] * anisotropyV.x + tbn[ 1 ] * anisotropyV.y;
	material.anisotropyB = tbn[ 1 ] * anisotropyV.x - tbn[ 0 ] * anisotropyV.y;
#endif`,Z1=`struct PhysicalMaterial {
	vec3 diffuseColor;
	float roughness;
	vec3 specularColor;
	float specularF90;
	#ifdef USE_CLEARCOAT
		float clearcoat;
		float clearcoatRoughness;
		vec3 clearcoatF0;
		float clearcoatF90;
	#endif
	#ifdef USE_IRIDESCENCE
		float iridescence;
		float iridescenceIOR;
		float iridescenceThickness;
		vec3 iridescenceFresnel;
		vec3 iridescenceF0;
	#endif
	#ifdef USE_SHEEN
		vec3 sheenColor;
		float sheenRoughness;
	#endif
	#ifdef IOR
		float ior;
	#endif
	#ifdef USE_TRANSMISSION
		float transmission;
		float transmissionAlpha;
		float thickness;
		float attenuationDistance;
		vec3 attenuationColor;
	#endif
	#ifdef USE_ANISOTROPY
		float anisotropy;
		float alphaT;
		vec3 anisotropyT;
		vec3 anisotropyB;
	#endif
};
vec3 clearcoatSpecularDirect = vec3( 0.0 );
vec3 clearcoatSpecularIndirect = vec3( 0.0 );
vec3 sheenSpecularDirect = vec3( 0.0 );
vec3 sheenSpecularIndirect = vec3(0.0 );
vec3 Schlick_to_F0( const in vec3 f, const in float f90, const in float dotVH ) {
    float x = clamp( 1.0 - dotVH, 0.0, 1.0 );
    float x2 = x * x;
    float x5 = clamp( x * x2 * x2, 0.0, 0.9999 );
    return ( f - vec3( f90 ) * x5 ) / ( 1.0 - x5 );
}
float V_GGX_SmithCorrelated( const in float alpha, const in float dotNL, const in float dotNV ) {
	float a2 = pow2( alpha );
	float gv = dotNL * sqrt( a2 + ( 1.0 - a2 ) * pow2( dotNV ) );
	float gl = dotNV * sqrt( a2 + ( 1.0 - a2 ) * pow2( dotNL ) );
	return 0.5 / max( gv + gl, EPSILON );
}
float D_GGX( const in float alpha, const in float dotNH ) {
	float a2 = pow2( alpha );
	float denom = pow2( dotNH ) * ( a2 - 1.0 ) + 1.0;
	return RECIPROCAL_PI * a2 / pow2( denom );
}
#ifdef USE_ANISOTROPY
	float V_GGX_SmithCorrelated_Anisotropic( const in float alphaT, const in float alphaB, const in float dotTV, const in float dotBV, const in float dotTL, const in float dotBL, const in float dotNV, const in float dotNL ) {
		float gv = dotNL * length( vec3( alphaT * dotTV, alphaB * dotBV, dotNV ) );
		float gl = dotNV * length( vec3( alphaT * dotTL, alphaB * dotBL, dotNL ) );
		float v = 0.5 / ( gv + gl );
		return saturate(v);
	}
	float D_GGX_Anisotropic( const in float alphaT, const in float alphaB, const in float dotNH, const in float dotTH, const in float dotBH ) {
		float a2 = alphaT * alphaB;
		highp vec3 v = vec3( alphaB * dotTH, alphaT * dotBH, a2 * dotNH );
		highp float v2 = dot( v, v );
		float w2 = a2 / v2;
		return RECIPROCAL_PI * a2 * pow2 ( w2 );
	}
#endif
#ifdef USE_CLEARCOAT
	vec3 BRDF_GGX_Clearcoat( const in vec3 lightDir, const in vec3 viewDir, const in vec3 normal, const in PhysicalMaterial material) {
		vec3 f0 = material.clearcoatF0;
		float f90 = material.clearcoatF90;
		float roughness = material.clearcoatRoughness;
		float alpha = pow2( roughness );
		vec3 halfDir = normalize( lightDir + viewDir );
		float dotNL = saturate( dot( normal, lightDir ) );
		float dotNV = saturate( dot( normal, viewDir ) );
		float dotNH = saturate( dot( normal, halfDir ) );
		float dotVH = saturate( dot( viewDir, halfDir ) );
		vec3 F = F_Schlick( f0, f90, dotVH );
		float V = V_GGX_SmithCorrelated( alpha, dotNL, dotNV );
		float D = D_GGX( alpha, dotNH );
		return F * ( V * D );
	}
#endif
vec3 BRDF_GGX( const in vec3 lightDir, const in vec3 viewDir, const in vec3 normal, const in PhysicalMaterial material ) {
	vec3 f0 = material.specularColor;
	float f90 = material.specularF90;
	float roughness = material.roughness;
	float alpha = pow2( roughness );
	vec3 halfDir = normalize( lightDir + viewDir );
	float dotNL = saturate( dot( normal, lightDir ) );
	float dotNV = saturate( dot( normal, viewDir ) );
	float dotNH = saturate( dot( normal, halfDir ) );
	float dotVH = saturate( dot( viewDir, halfDir ) );
	vec3 F = F_Schlick( f0, f90, dotVH );
	#ifdef USE_IRIDESCENCE
		F = mix( F, material.iridescenceFresnel, material.iridescence );
	#endif
	#ifdef USE_ANISOTROPY
		float dotTL = dot( material.anisotropyT, lightDir );
		float dotTV = dot( material.anisotropyT, viewDir );
		float dotTH = dot( material.anisotropyT, halfDir );
		float dotBL = dot( material.anisotropyB, lightDir );
		float dotBV = dot( material.anisotropyB, viewDir );
		float dotBH = dot( material.anisotropyB, halfDir );
		float V = V_GGX_SmithCorrelated_Anisotropic( material.alphaT, alpha, dotTV, dotBV, dotTL, dotBL, dotNV, dotNL );
		float D = D_GGX_Anisotropic( material.alphaT, alpha, dotNH, dotTH, dotBH );
	#else
		float V = V_GGX_SmithCorrelated( alpha, dotNL, dotNV );
		float D = D_GGX( alpha, dotNH );
	#endif
	return F * ( V * D );
}
vec2 LTC_Uv( const in vec3 N, const in vec3 V, const in float roughness ) {
	const float LUT_SIZE = 64.0;
	const float LUT_SCALE = ( LUT_SIZE - 1.0 ) / LUT_SIZE;
	const float LUT_BIAS = 0.5 / LUT_SIZE;
	float dotNV = saturate( dot( N, V ) );
	vec2 uv = vec2( roughness, sqrt( 1.0 - dotNV ) );
	uv = uv * LUT_SCALE + LUT_BIAS;
	return uv;
}
float LTC_ClippedSphereFormFactor( const in vec3 f ) {
	float l = length( f );
	return max( ( l * l + f.z ) / ( l + 1.0 ), 0.0 );
}
vec3 LTC_EdgeVectorFormFactor( const in vec3 v1, const in vec3 v2 ) {
	float x = dot( v1, v2 );
	float y = abs( x );
	float a = 0.8543985 + ( 0.4965155 + 0.0145206 * y ) * y;
	float b = 3.4175940 + ( 4.1616724 + y ) * y;
	float v = a / b;
	float theta_sintheta = ( x > 0.0 ) ? v : 0.5 * inversesqrt( max( 1.0 - x * x, 1e-7 ) ) - v;
	return cross( v1, v2 ) * theta_sintheta;
}
vec3 LTC_Evaluate( const in vec3 N, const in vec3 V, const in vec3 P, const in mat3 mInv, const in vec3 rectCoords[ 4 ] ) {
	vec3 v1 = rectCoords[ 1 ] - rectCoords[ 0 ];
	vec3 v2 = rectCoords[ 3 ] - rectCoords[ 0 ];
	vec3 lightNormal = cross( v1, v2 );
	if( dot( lightNormal, P - rectCoords[ 0 ] ) < 0.0 ) return vec3( 0.0 );
	vec3 T1, T2;
	T1 = normalize( V - N * dot( V, N ) );
	T2 = - cross( N, T1 );
	mat3 mat = mInv * transposeMat3( mat3( T1, T2, N ) );
	vec3 coords[ 4 ];
	coords[ 0 ] = mat * ( rectCoords[ 0 ] - P );
	coords[ 1 ] = mat * ( rectCoords[ 1 ] - P );
	coords[ 2 ] = mat * ( rectCoords[ 2 ] - P );
	coords[ 3 ] = mat * ( rectCoords[ 3 ] - P );
	coords[ 0 ] = normalize( coords[ 0 ] );
	coords[ 1 ] = normalize( coords[ 1 ] );
	coords[ 2 ] = normalize( coords[ 2 ] );
	coords[ 3 ] = normalize( coords[ 3 ] );
	vec3 vectorFormFactor = vec3( 0.0 );
	vectorFormFactor += LTC_EdgeVectorFormFactor( coords[ 0 ], coords[ 1 ] );
	vectorFormFactor += LTC_EdgeVectorFormFactor( coords[ 1 ], coords[ 2 ] );
	vectorFormFactor += LTC_EdgeVectorFormFactor( coords[ 2 ], coords[ 3 ] );
	vectorFormFactor += LTC_EdgeVectorFormFactor( coords[ 3 ], coords[ 0 ] );
	float result = LTC_ClippedSphereFormFactor( vectorFormFactor );
	return vec3( result );
}
#if defined( USE_SHEEN )
float D_Charlie( float roughness, float dotNH ) {
	float alpha = pow2( roughness );
	float invAlpha = 1.0 / alpha;
	float cos2h = dotNH * dotNH;
	float sin2h = max( 1.0 - cos2h, 0.0078125 );
	return ( 2.0 + invAlpha ) * pow( sin2h, invAlpha * 0.5 ) / ( 2.0 * PI );
}
float V_Neubelt( float dotNV, float dotNL ) {
	return saturate( 1.0 / ( 4.0 * ( dotNL + dotNV - dotNL * dotNV ) ) );
}
vec3 BRDF_Sheen( const in vec3 lightDir, const in vec3 viewDir, const in vec3 normal, vec3 sheenColor, const in float sheenRoughness ) {
	vec3 halfDir = normalize( lightDir + viewDir );
	float dotNL = saturate( dot( normal, lightDir ) );
	float dotNV = saturate( dot( normal, viewDir ) );
	float dotNH = saturate( dot( normal, halfDir ) );
	float D = D_Charlie( sheenRoughness, dotNH );
	float V = V_Neubelt( dotNV, dotNL );
	return sheenColor * ( D * V );
}
#endif
float IBLSheenBRDF( const in vec3 normal, const in vec3 viewDir, const in float roughness ) {
	float dotNV = saturate( dot( normal, viewDir ) );
	float r2 = roughness * roughness;
	float a = roughness < 0.25 ? -339.2 * r2 + 161.4 * roughness - 25.9 : -8.48 * r2 + 14.3 * roughness - 9.95;
	float b = roughness < 0.25 ? 44.0 * r2 - 23.7 * roughness + 3.26 : 1.97 * r2 - 3.27 * roughness + 0.72;
	float DG = exp( a * dotNV + b ) + ( roughness < 0.25 ? 0.0 : 0.1 * ( roughness - 0.25 ) );
	return saturate( DG * RECIPROCAL_PI );
}
vec2 DFGApprox( const in vec3 normal, const in vec3 viewDir, const in float roughness ) {
	float dotNV = saturate( dot( normal, viewDir ) );
	const vec4 c0 = vec4( - 1, - 0.0275, - 0.572, 0.022 );
	const vec4 c1 = vec4( 1, 0.0425, 1.04, - 0.04 );
	vec4 r = roughness * c0 + c1;
	float a004 = min( r.x * r.x, exp2( - 9.28 * dotNV ) ) * r.x + r.y;
	vec2 fab = vec2( - 1.04, 1.04 ) * a004 + r.zw;
	return fab;
}
vec3 EnvironmentBRDF( const in vec3 normal, const in vec3 viewDir, const in vec3 specularColor, const in float specularF90, const in float roughness ) {
	vec2 fab = DFGApprox( normal, viewDir, roughness );
	return specularColor * fab.x + specularF90 * fab.y;
}
#ifdef USE_IRIDESCENCE
void computeMultiscatteringIridescence( const in vec3 normal, const in vec3 viewDir, const in vec3 specularColor, const in float specularF90, const in float iridescence, const in vec3 iridescenceF0, const in float roughness, inout vec3 singleScatter, inout vec3 multiScatter ) {
#else
void computeMultiscattering( const in vec3 normal, const in vec3 viewDir, const in vec3 specularColor, const in float specularF90, const in float roughness, inout vec3 singleScatter, inout vec3 multiScatter ) {
#endif
	vec2 fab = DFGApprox( normal, viewDir, roughness );
	#ifdef USE_IRIDESCENCE
		vec3 Fr = mix( specularColor, iridescenceF0, iridescence );
	#else
		vec3 Fr = specularColor;
	#endif
	vec3 FssEss = Fr * fab.x + specularF90 * fab.y;
	float Ess = fab.x + fab.y;
	float Ems = 1.0 - Ess;
	vec3 Favg = Fr + ( 1.0 - Fr ) * 0.047619;	vec3 Fms = FssEss * Favg / ( 1.0 - Ems * Favg );
	singleScatter += FssEss;
	multiScatter += Fms * Ems;
}
#if NUM_RECT_AREA_LIGHTS > 0
	void RE_Direct_RectArea_Physical( const in RectAreaLight rectAreaLight, const in vec3 geometryPosition, const in vec3 geometryNormal, const in vec3 geometryViewDir, const in vec3 geometryClearcoatNormal, const in PhysicalMaterial material, inout ReflectedLight reflectedLight ) {
		vec3 normal = geometryNormal;
		vec3 viewDir = geometryViewDir;
		vec3 position = geometryPosition;
		vec3 lightPos = rectAreaLight.position;
		vec3 halfWidth = rectAreaLight.halfWidth;
		vec3 halfHeight = rectAreaLight.halfHeight;
		vec3 lightColor = rectAreaLight.color;
		float roughness = material.roughness;
		vec3 rectCoords[ 4 ];
		rectCoords[ 0 ] = lightPos + halfWidth - halfHeight;		rectCoords[ 1 ] = lightPos - halfWidth - halfHeight;
		rectCoords[ 2 ] = lightPos - halfWidth + halfHeight;
		rectCoords[ 3 ] = lightPos + halfWidth + halfHeight;
		vec2 uv = LTC_Uv( normal, viewDir, roughness );
		vec4 t1 = texture2D( ltc_1, uv );
		vec4 t2 = texture2D( ltc_2, uv );
		mat3 mInv = mat3(
			vec3( t1.x, 0, t1.y ),
			vec3(    0, 1,    0 ),
			vec3( t1.z, 0, t1.w )
		);
		vec3 fresnel = ( material.specularColor * t2.x + ( vec3( 1.0 ) - material.specularColor ) * t2.y );
		reflectedLight.directSpecular += lightColor * fresnel * LTC_Evaluate( normal, viewDir, position, mInv, rectCoords );
		reflectedLight.directDiffuse += lightColor * material.diffuseColor * LTC_Evaluate( normal, viewDir, position, mat3( 1.0 ), rectCoords );
	}
#endif
void RE_Direct_Physical( const in IncidentLight directLight, const in vec3 geometryPosition, const in vec3 geometryNormal, const in vec3 geometryViewDir, const in vec3 geometryClearcoatNormal, const in PhysicalMaterial material, inout ReflectedLight reflectedLight ) {
	float dotNL = saturate( dot( geometryNormal, directLight.direction ) );
	vec3 irradiance = dotNL * directLight.color;
	#ifdef USE_CLEARCOAT
		float dotNLcc = saturate( dot( geometryClearcoatNormal, directLight.direction ) );
		vec3 ccIrradiance = dotNLcc * directLight.color;
		clearcoatSpecularDirect += ccIrradiance * BRDF_GGX_Clearcoat( directLight.direction, geometryViewDir, geometryClearcoatNormal, material );
	#endif
	#ifdef USE_SHEEN
		sheenSpecularDirect += irradiance * BRDF_Sheen( directLight.direction, geometryViewDir, geometryNormal, material.sheenColor, material.sheenRoughness );
	#endif
	reflectedLight.directSpecular += irradiance * BRDF_GGX( directLight.direction, geometryViewDir, geometryNormal, material );
	reflectedLight.directDiffuse += irradiance * BRDF_Lambert( material.diffuseColor );
}
void RE_IndirectDiffuse_Physical( const in vec3 irradiance, const in vec3 geometryPosition, const in vec3 geometryNormal, const in vec3 geometryViewDir, const in vec3 geometryClearcoatNormal, const in PhysicalMaterial material, inout ReflectedLight reflectedLight ) {
	reflectedLight.indirectDiffuse += irradiance * BRDF_Lambert( material.diffuseColor );
}
void RE_IndirectSpecular_Physical( const in vec3 radiance, const in vec3 irradiance, const in vec3 clearcoatRadiance, const in vec3 geometryPosition, const in vec3 geometryNormal, const in vec3 geometryViewDir, const in vec3 geometryClearcoatNormal, const in PhysicalMaterial material, inout ReflectedLight reflectedLight) {
	#ifdef USE_CLEARCOAT
		clearcoatSpecularIndirect += clearcoatRadiance * EnvironmentBRDF( geometryClearcoatNormal, geometryViewDir, material.clearcoatF0, material.clearcoatF90, material.clearcoatRoughness );
	#endif
	#ifdef USE_SHEEN
		sheenSpecularIndirect += irradiance * material.sheenColor * IBLSheenBRDF( geometryNormal, geometryViewDir, material.sheenRoughness );
	#endif
	vec3 singleScattering = vec3( 0.0 );
	vec3 multiScattering = vec3( 0.0 );
	vec3 cosineWeightedIrradiance = irradiance * RECIPROCAL_PI;
	#ifdef USE_IRIDESCENCE
		computeMultiscatteringIridescence( geometryNormal, geometryViewDir, material.specularColor, material.specularF90, material.iridescence, material.iridescenceFresnel, material.roughness, singleScattering, multiScattering );
	#else
		computeMultiscattering( geometryNormal, geometryViewDir, material.specularColor, material.specularF90, material.roughness, singleScattering, multiScattering );
	#endif
	vec3 totalScattering = singleScattering + multiScattering;
	vec3 diffuse = material.diffuseColor * ( 1.0 - max( max( totalScattering.r, totalScattering.g ), totalScattering.b ) );
	reflectedLight.indirectSpecular += radiance * singleScattering;
	reflectedLight.indirectSpecular += multiScattering * cosineWeightedIrradiance;
	reflectedLight.indirectDiffuse += diffuse * cosineWeightedIrradiance;
}
#define RE_Direct				RE_Direct_Physical
#define RE_Direct_RectArea		RE_Direct_RectArea_Physical
#define RE_IndirectDiffuse		RE_IndirectDiffuse_Physical
#define RE_IndirectSpecular		RE_IndirectSpecular_Physical
float computeSpecularOcclusion( const in float dotNV, const in float ambientOcclusion, const in float roughness ) {
	return saturate( pow( dotNV + ambientOcclusion, exp2( - 16.0 * roughness - 1.0 ) ) - 1.0 + ambientOcclusion );
}`,J1=`
vec3 geometryPosition = - vViewPosition;
vec3 geometryNormal = normal;
vec3 geometryViewDir = ( isOrthographic ) ? vec3( 0, 0, 1 ) : normalize( vViewPosition );
vec3 geometryClearcoatNormal = vec3( 0.0 );
#ifdef USE_CLEARCOAT
	geometryClearcoatNormal = clearcoatNormal;
#endif
#ifdef USE_IRIDESCENCE
	float dotNVi = saturate( dot( normal, geometryViewDir ) );
	if ( material.iridescenceThickness == 0.0 ) {
		material.iridescence = 0.0;
	} else {
		material.iridescence = saturate( material.iridescence );
	}
	if ( material.iridescence > 0.0 ) {
		material.iridescenceFresnel = evalIridescence( 1.0, material.iridescenceIOR, dotNVi, material.iridescenceThickness, material.specularColor );
		material.iridescenceF0 = Schlick_to_F0( material.iridescenceFresnel, 1.0, dotNVi );
	}
#endif
IncidentLight directLight;
#if ( NUM_POINT_LIGHTS > 0 ) && defined( RE_Direct )
	PointLight pointLight;
	#if defined( USE_SHADOWMAP ) && NUM_POINT_LIGHT_SHADOWS > 0
	PointLightShadow pointLightShadow;
	#endif
	#pragma unroll_loop_start
	for ( int i = 0; i < NUM_POINT_LIGHTS; i ++ ) {
		pointLight = pointLights[ i ];
		getPointLightInfo( pointLight, geometryPosition, directLight );
		#if defined( USE_SHADOWMAP ) && ( UNROLLED_LOOP_INDEX < NUM_POINT_LIGHT_SHADOWS )
		pointLightShadow = pointLightShadows[ i ];
		directLight.color *= ( directLight.visible && receiveShadow ) ? getPointShadow( pointShadowMap[ i ], pointLightShadow.shadowMapSize, pointLightShadow.shadowBias, pointLightShadow.shadowRadius, vPointShadowCoord[ i ], pointLightShadow.shadowCameraNear, pointLightShadow.shadowCameraFar ) : 1.0;
		#endif
		RE_Direct( directLight, geometryPosition, geometryNormal, geometryViewDir, geometryClearcoatNormal, material, reflectedLight );
	}
	#pragma unroll_loop_end
#endif
#if ( NUM_SPOT_LIGHTS > 0 ) && defined( RE_Direct )
	SpotLight spotLight;
	vec4 spotColor;
	vec3 spotLightCoord;
	bool inSpotLightMap;
	#if defined( USE_SHADOWMAP ) && NUM_SPOT_LIGHT_SHADOWS > 0
	SpotLightShadow spotLightShadow;
	#endif
	#pragma unroll_loop_start
	for ( int i = 0; i < NUM_SPOT_LIGHTS; i ++ ) {
		spotLight = spotLights[ i ];
		getSpotLightInfo( spotLight, geometryPosition, directLight );
		#if ( UNROLLED_LOOP_INDEX < NUM_SPOT_LIGHT_SHADOWS_WITH_MAPS )
		#define SPOT_LIGHT_MAP_INDEX UNROLLED_LOOP_INDEX
		#elif ( UNROLLED_LOOP_INDEX < NUM_SPOT_LIGHT_SHADOWS )
		#define SPOT_LIGHT_MAP_INDEX NUM_SPOT_LIGHT_MAPS
		#else
		#define SPOT_LIGHT_MAP_INDEX ( UNROLLED_LOOP_INDEX - NUM_SPOT_LIGHT_SHADOWS + NUM_SPOT_LIGHT_SHADOWS_WITH_MAPS )
		#endif
		#if ( SPOT_LIGHT_MAP_INDEX < NUM_SPOT_LIGHT_MAPS )
			spotLightCoord = vSpotLightCoord[ i ].xyz / vSpotLightCoord[ i ].w;
			inSpotLightMap = all( lessThan( abs( spotLightCoord * 2. - 1. ), vec3( 1.0 ) ) );
			spotColor = texture2D( spotLightMap[ SPOT_LIGHT_MAP_INDEX ], spotLightCoord.xy );
			directLight.color = inSpotLightMap ? directLight.color * spotColor.rgb : directLight.color;
		#endif
		#undef SPOT_LIGHT_MAP_INDEX
		#if defined( USE_SHADOWMAP ) && ( UNROLLED_LOOP_INDEX < NUM_SPOT_LIGHT_SHADOWS )
		spotLightShadow = spotLightShadows[ i ];
		directLight.color *= ( directLight.visible && receiveShadow ) ? getShadow( spotShadowMap[ i ], spotLightShadow.shadowMapSize, spotLightShadow.shadowBias, spotLightShadow.shadowRadius, vSpotLightCoord[ i ] ) : 1.0;
		#endif
		RE_Direct( directLight, geometryPosition, geometryNormal, geometryViewDir, geometryClearcoatNormal, material, reflectedLight );
	}
	#pragma unroll_loop_end
#endif
#if ( NUM_DIR_LIGHTS > 0 ) && defined( RE_Direct )
	DirectionalLight directionalLight;
	#if defined( USE_SHADOWMAP ) && NUM_DIR_LIGHT_SHADOWS > 0
	DirectionalLightShadow directionalLightShadow;
	#endif
	#pragma unroll_loop_start
	for ( int i = 0; i < NUM_DIR_LIGHTS; i ++ ) {
		directionalLight = directionalLights[ i ];
		getDirectionalLightInfo( directionalLight, directLight );
		#if defined( USE_SHADOWMAP ) && ( UNROLLED_LOOP_INDEX < NUM_DIR_LIGHT_SHADOWS )
		directionalLightShadow = directionalLightShadows[ i ];
		directLight.color *= ( directLight.visible && receiveShadow ) ? getShadow( directionalShadowMap[ i ], directionalLightShadow.shadowMapSize, directionalLightShadow.shadowBias, directionalLightShadow.shadowRadius, vDirectionalShadowCoord[ i ] ) : 1.0;
		#endif
		RE_Direct( directLight, geometryPosition, geometryNormal, geometryViewDir, geometryClearcoatNormal, material, reflectedLight );
	}
	#pragma unroll_loop_end
#endif
#if ( NUM_RECT_AREA_LIGHTS > 0 ) && defined( RE_Direct_RectArea )
	RectAreaLight rectAreaLight;
	#pragma unroll_loop_start
	for ( int i = 0; i < NUM_RECT_AREA_LIGHTS; i ++ ) {
		rectAreaLight = rectAreaLights[ i ];
		RE_Direct_RectArea( rectAreaLight, geometryPosition, geometryNormal, geometryViewDir, geometryClearcoatNormal, material, reflectedLight );
	}
	#pragma unroll_loop_end
#endif
#if defined( RE_IndirectDiffuse )
	vec3 iblIrradiance = vec3( 0.0 );
	vec3 irradiance = getAmbientLightIrradiance( ambientLightColor );
	#if defined( USE_LIGHT_PROBES )
		irradiance += getLightProbeIrradiance( lightProbe, geometryNormal );
	#endif
	#if ( NUM_HEMI_LIGHTS > 0 )
		#pragma unroll_loop_start
		for ( int i = 0; i < NUM_HEMI_LIGHTS; i ++ ) {
			irradiance += getHemisphereLightIrradiance( hemisphereLights[ i ], geometryNormal );
		}
		#pragma unroll_loop_end
	#endif
#endif
#if defined( RE_IndirectSpecular )
	vec3 radiance = vec3( 0.0 );
	vec3 clearcoatRadiance = vec3( 0.0 );
#endif`,$1=`#if defined( RE_IndirectDiffuse )
	#ifdef USE_LIGHTMAP
		vec4 lightMapTexel = texture2D( lightMap, vLightMapUv );
		vec3 lightMapIrradiance = lightMapTexel.rgb * lightMapIntensity;
		irradiance += lightMapIrradiance;
	#endif
	#if defined( USE_ENVMAP ) && defined( STANDARD ) && defined( ENVMAP_TYPE_CUBE_UV )
		iblIrradiance += getIBLIrradiance( geometryNormal );
	#endif
#endif
#if defined( USE_ENVMAP ) && defined( RE_IndirectSpecular )
	#ifdef USE_ANISOTROPY
		radiance += getIBLAnisotropyRadiance( geometryViewDir, geometryNormal, material.roughness, material.anisotropyB, material.anisotropy );
	#else
		radiance += getIBLRadiance( geometryViewDir, geometryNormal, material.roughness );
	#endif
	#ifdef USE_CLEARCOAT
		clearcoatRadiance += getIBLRadiance( geometryViewDir, geometryClearcoatNormal, material.clearcoatRoughness );
	#endif
#endif`,K1=`#if defined( RE_IndirectDiffuse )
	RE_IndirectDiffuse( irradiance, geometryPosition, geometryNormal, geometryViewDir, geometryClearcoatNormal, material, reflectedLight );
#endif
#if defined( RE_IndirectSpecular )
	RE_IndirectSpecular( radiance, iblIrradiance, clearcoatRadiance, geometryPosition, geometryNormal, geometryViewDir, geometryClearcoatNormal, material, reflectedLight );
#endif`,j1=`#if defined( USE_LOGDEPTHBUF ) && defined( USE_LOGDEPTHBUF_EXT )
	gl_FragDepthEXT = vIsPerspective == 0.0 ? gl_FragCoord.z : log2( vFragDepth ) * logDepthBufFC * 0.5;
#endif`,Q1=`#if defined( USE_LOGDEPTHBUF ) && defined( USE_LOGDEPTHBUF_EXT )
	uniform float logDepthBufFC;
	varying float vFragDepth;
	varying float vIsPerspective;
#endif`,eM=`#ifdef USE_LOGDEPTHBUF
	#ifdef USE_LOGDEPTHBUF_EXT
		varying float vFragDepth;
		varying float vIsPerspective;
	#else
		uniform float logDepthBufFC;
	#endif
#endif`,tM=`#ifdef USE_LOGDEPTHBUF
	#ifdef USE_LOGDEPTHBUF_EXT
		vFragDepth = 1.0 + gl_Position.w;
		vIsPerspective = float( isPerspectiveMatrix( projectionMatrix ) );
	#else
		if ( isPerspectiveMatrix( projectionMatrix ) ) {
			gl_Position.z = log2( max( EPSILON, gl_Position.w + 1.0 ) ) * logDepthBufFC - 1.0;
			gl_Position.z *= gl_Position.w;
		}
	#endif
#endif`,nM=`#ifdef USE_MAP
	vec4 sampledDiffuseColor = texture2D( map, vMapUv );
	#ifdef DECODE_VIDEO_TEXTURE
		sampledDiffuseColor = vec4( mix( pow( sampledDiffuseColor.rgb * 0.9478672986 + vec3( 0.0521327014 ), vec3( 2.4 ) ), sampledDiffuseColor.rgb * 0.0773993808, vec3( lessThanEqual( sampledDiffuseColor.rgb, vec3( 0.04045 ) ) ) ), sampledDiffuseColor.w );
	
	#endif
	diffuseColor *= sampledDiffuseColor;
#endif`,iM=`#ifdef USE_MAP
	uniform sampler2D map;
#endif`,sM=`#if defined( USE_MAP ) || defined( USE_ALPHAMAP )
	#if defined( USE_POINTS_UV )
		vec2 uv = vUv;
	#else
		vec2 uv = ( uvTransform * vec3( gl_PointCoord.x, 1.0 - gl_PointCoord.y, 1 ) ).xy;
	#endif
#endif
#ifdef USE_MAP
	diffuseColor *= texture2D( map, uv );
#endif
#ifdef USE_ALPHAMAP
	diffuseColor.a *= texture2D( alphaMap, uv ).g;
#endif`,rM=`#if defined( USE_POINTS_UV )
	varying vec2 vUv;
#else
	#if defined( USE_MAP ) || defined( USE_ALPHAMAP )
		uniform mat3 uvTransform;
	#endif
#endif
#ifdef USE_MAP
	uniform sampler2D map;
#endif
#ifdef USE_ALPHAMAP
	uniform sampler2D alphaMap;
#endif`,oM=`float metalnessFactor = metalness;
#ifdef USE_METALNESSMAP
	vec4 texelMetalness = texture2D( metalnessMap, vMetalnessMapUv );
	metalnessFactor *= texelMetalness.b;
#endif`,aM=`#ifdef USE_METALNESSMAP
	uniform sampler2D metalnessMap;
#endif`,lM=`#if defined( USE_MORPHCOLORS ) && defined( MORPHTARGETS_TEXTURE )
	vColor *= morphTargetBaseInfluence;
	for ( int i = 0; i < MORPHTARGETS_COUNT; i ++ ) {
		#if defined( USE_COLOR_ALPHA )
			if ( morphTargetInfluences[ i ] != 0.0 ) vColor += getMorph( gl_VertexID, i, 2 ) * morphTargetInfluences[ i ];
		#elif defined( USE_COLOR )
			if ( morphTargetInfluences[ i ] != 0.0 ) vColor += getMorph( gl_VertexID, i, 2 ).rgb * morphTargetInfluences[ i ];
		#endif
	}
#endif`,cM=`#ifdef USE_MORPHNORMALS
	objectNormal *= morphTargetBaseInfluence;
	#ifdef MORPHTARGETS_TEXTURE
		for ( int i = 0; i < MORPHTARGETS_COUNT; i ++ ) {
			if ( morphTargetInfluences[ i ] != 0.0 ) objectNormal += getMorph( gl_VertexID, i, 1 ).xyz * morphTargetInfluences[ i ];
		}
	#else
		objectNormal += morphNormal0 * morphTargetInfluences[ 0 ];
		objectNormal += morphNormal1 * morphTargetInfluences[ 1 ];
		objectNormal += morphNormal2 * morphTargetInfluences[ 2 ];
		objectNormal += morphNormal3 * morphTargetInfluences[ 3 ];
	#endif
#endif`,hM=`#ifdef USE_MORPHTARGETS
	uniform float morphTargetBaseInfluence;
	#ifdef MORPHTARGETS_TEXTURE
		uniform float morphTargetInfluences[ MORPHTARGETS_COUNT ];
		uniform sampler2DArray morphTargetsTexture;
		uniform ivec2 morphTargetsTextureSize;
		vec4 getMorph( const in int vertexIndex, const in int morphTargetIndex, const in int offset ) {
			int texelIndex = vertexIndex * MORPHTARGETS_TEXTURE_STRIDE + offset;
			int y = texelIndex / morphTargetsTextureSize.x;
			int x = texelIndex - y * morphTargetsTextureSize.x;
			ivec3 morphUV = ivec3( x, y, morphTargetIndex );
			return texelFetch( morphTargetsTexture, morphUV, 0 );
		}
	#else
		#ifndef USE_MORPHNORMALS
			uniform float morphTargetInfluences[ 8 ];
		#else
			uniform float morphTargetInfluences[ 4 ];
		#endif
	#endif
#endif`,uM=`#ifdef USE_MORPHTARGETS
	transformed *= morphTargetBaseInfluence;
	#ifdef MORPHTARGETS_TEXTURE
		for ( int i = 0; i < MORPHTARGETS_COUNT; i ++ ) {
			if ( morphTargetInfluences[ i ] != 0.0 ) transformed += getMorph( gl_VertexID, i, 0 ).xyz * morphTargetInfluences[ i ];
		}
	#else
		transformed += morphTarget0 * morphTargetInfluences[ 0 ];
		transformed += morphTarget1 * morphTargetInfluences[ 1 ];
		transformed += morphTarget2 * morphTargetInfluences[ 2 ];
		transformed += morphTarget3 * morphTargetInfluences[ 3 ];
		#ifndef USE_MORPHNORMALS
			transformed += morphTarget4 * morphTargetInfluences[ 4 ];
			transformed += morphTarget5 * morphTargetInfluences[ 5 ];
			transformed += morphTarget6 * morphTargetInfluences[ 6 ];
			transformed += morphTarget7 * morphTargetInfluences[ 7 ];
		#endif
	#endif
#endif`,fM=`float faceDirection = gl_FrontFacing ? 1.0 : - 1.0;
#ifdef FLAT_SHADED
	vec3 fdx = dFdx( vViewPosition );
	vec3 fdy = dFdy( vViewPosition );
	vec3 normal = normalize( cross( fdx, fdy ) );
#else
	vec3 normal = normalize( vNormal );
	#ifdef DOUBLE_SIDED
		normal *= faceDirection;
	#endif
#endif
#if defined( USE_NORMALMAP_TANGENTSPACE ) || defined( USE_CLEARCOAT_NORMALMAP ) || defined( USE_ANISOTROPY )
	#ifdef USE_TANGENT
		mat3 tbn = mat3( normalize( vTangent ), normalize( vBitangent ), normal );
	#else
		mat3 tbn = getTangentFrame( - vViewPosition, normal,
		#if defined( USE_NORMALMAP )
			vNormalMapUv
		#elif defined( USE_CLEARCOAT_NORMALMAP )
			vClearcoatNormalMapUv
		#else
			vUv
		#endif
		);
	#endif
	#if defined( DOUBLE_SIDED ) && ! defined( FLAT_SHADED )
		tbn[0] *= faceDirection;
		tbn[1] *= faceDirection;
	#endif
#endif
#ifdef USE_CLEARCOAT_NORMALMAP
	#ifdef USE_TANGENT
		mat3 tbn2 = mat3( normalize( vTangent ), normalize( vBitangent ), normal );
	#else
		mat3 tbn2 = getTangentFrame( - vViewPosition, normal, vClearcoatNormalMapUv );
	#endif
	#if defined( DOUBLE_SIDED ) && ! defined( FLAT_SHADED )
		tbn2[0] *= faceDirection;
		tbn2[1] *= faceDirection;
	#endif
#endif
vec3 nonPerturbedNormal = normal;`,dM=`#ifdef USE_NORMALMAP_OBJECTSPACE
	normal = texture2D( normalMap, vNormalMapUv ).xyz * 2.0 - 1.0;
	#ifdef FLIP_SIDED
		normal = - normal;
	#endif
	#ifdef DOUBLE_SIDED
		normal = normal * faceDirection;
	#endif
	normal = normalize( normalMatrix * normal );
#elif defined( USE_NORMALMAP_TANGENTSPACE )
	vec3 mapN = texture2D( normalMap, vNormalMapUv ).xyz * 2.0 - 1.0;
	mapN.xy *= normalScale;
	normal = normalize( tbn * mapN );
#elif defined( USE_BUMPMAP )
	normal = perturbNormalArb( - vViewPosition, normal, dHdxy_fwd(), faceDirection );
#endif`,pM=`#ifndef FLAT_SHADED
	varying vec3 vNormal;
	#ifdef USE_TANGENT
		varying vec3 vTangent;
		varying vec3 vBitangent;
	#endif
#endif`,mM=`#ifndef FLAT_SHADED
	varying vec3 vNormal;
	#ifdef USE_TANGENT
		varying vec3 vTangent;
		varying vec3 vBitangent;
	#endif
#endif`,gM=`#ifndef FLAT_SHADED
	vNormal = normalize( transformedNormal );
	#ifdef USE_TANGENT
		vTangent = normalize( transformedTangent );
		vBitangent = normalize( cross( vNormal, vTangent ) * tangent.w );
	#endif
#endif`,_M=`#ifdef USE_NORMALMAP
	uniform sampler2D normalMap;
	uniform vec2 normalScale;
#endif
#ifdef USE_NORMALMAP_OBJECTSPACE
	uniform mat3 normalMatrix;
#endif
#if ! defined ( USE_TANGENT ) && ( defined ( USE_NORMALMAP_TANGENTSPACE ) || defined ( USE_CLEARCOAT_NORMALMAP ) || defined( USE_ANISOTROPY ) )
	mat3 getTangentFrame( vec3 eye_pos, vec3 surf_norm, vec2 uv ) {
		vec3 q0 = dFdx( eye_pos.xyz );
		vec3 q1 = dFdy( eye_pos.xyz );
		vec2 st0 = dFdx( uv.st );
		vec2 st1 = dFdy( uv.st );
		vec3 N = surf_norm;
		vec3 q1perp = cross( q1, N );
		vec3 q0perp = cross( N, q0 );
		vec3 T = q1perp * st0.x + q0perp * st1.x;
		vec3 B = q1perp * st0.y + q0perp * st1.y;
		float det = max( dot( T, T ), dot( B, B ) );
		float scale = ( det == 0.0 ) ? 0.0 : inversesqrt( det );
		return mat3( T * scale, B * scale, N );
	}
#endif`,yM=`#ifdef USE_CLEARCOAT
	vec3 clearcoatNormal = nonPerturbedNormal;
#endif`,xM=`#ifdef USE_CLEARCOAT_NORMALMAP
	vec3 clearcoatMapN = texture2D( clearcoatNormalMap, vClearcoatNormalMapUv ).xyz * 2.0 - 1.0;
	clearcoatMapN.xy *= clearcoatNormalScale;
	clearcoatNormal = normalize( tbn2 * clearcoatMapN );
#endif`,vM=`#ifdef USE_CLEARCOATMAP
	uniform sampler2D clearcoatMap;
#endif
#ifdef USE_CLEARCOAT_NORMALMAP
	uniform sampler2D clearcoatNormalMap;
	uniform vec2 clearcoatNormalScale;
#endif
#ifdef USE_CLEARCOAT_ROUGHNESSMAP
	uniform sampler2D clearcoatRoughnessMap;
#endif`,MM=`#ifdef USE_IRIDESCENCEMAP
	uniform sampler2D iridescenceMap;
#endif
#ifdef USE_IRIDESCENCE_THICKNESSMAP
	uniform sampler2D iridescenceThicknessMap;
#endif`,SM=`#ifdef OPAQUE
diffuseColor.a = 1.0;
#endif
#ifdef USE_TRANSMISSION
diffuseColor.a *= material.transmissionAlpha;
#endif
gl_FragColor = vec4( outgoingLight, diffuseColor.a );`,wM=`vec3 packNormalToRGB( const in vec3 normal ) {
	return normalize( normal ) * 0.5 + 0.5;
}
vec3 unpackRGBToNormal( const in vec3 rgb ) {
	return 2.0 * rgb.xyz - 1.0;
}
const float PackUpscale = 256. / 255.;const float UnpackDownscale = 255. / 256.;
const vec3 PackFactors = vec3( 256. * 256. * 256., 256. * 256., 256. );
const vec4 UnpackFactors = UnpackDownscale / vec4( PackFactors, 1. );
const float ShiftRight8 = 1. / 256.;
vec4 packDepthToRGBA( const in float v ) {
	vec4 r = vec4( fract( v * PackFactors ), v );
	r.yzw -= r.xyz * ShiftRight8;	return r * PackUpscale;
}
float unpackRGBAToDepth( const in vec4 v ) {
	return dot( v, UnpackFactors );
}
vec2 packDepthToRG( in highp float v ) {
	return packDepthToRGBA( v ).yx;
}
float unpackRGToDepth( const in highp vec2 v ) {
	return unpackRGBAToDepth( vec4( v.xy, 0.0, 0.0 ) );
}
vec4 pack2HalfToRGBA( vec2 v ) {
	vec4 r = vec4( v.x, fract( v.x * 255.0 ), v.y, fract( v.y * 255.0 ) );
	return vec4( r.x - r.y / 255.0, r.y, r.z - r.w / 255.0, r.w );
}
vec2 unpackRGBATo2Half( vec4 v ) {
	return vec2( v.x + ( v.y / 255.0 ), v.z + ( v.w / 255.0 ) );
}
float viewZToOrthographicDepth( const in float viewZ, const in float near, const in float far ) {
	return ( viewZ + near ) / ( near - far );
}
float orthographicDepthToViewZ( const in float depth, const in float near, const in float far ) {
	return depth * ( near - far ) - near;
}
float viewZToPerspectiveDepth( const in float viewZ, const in float near, const in float far ) {
	return ( ( near + viewZ ) * far ) / ( ( far - near ) * viewZ );
}
float perspectiveDepthToViewZ( const in float depth, const in float near, const in float far ) {
	return ( near * far ) / ( ( far - near ) * depth - far );
}`,EM=`#ifdef PREMULTIPLIED_ALPHA
	gl_FragColor.rgb *= gl_FragColor.a;
#endif`,bM=`vec4 mvPosition = vec4( transformed, 1.0 );
#ifdef USE_BATCHING
	mvPosition = batchingMatrix * mvPosition;
#endif
#ifdef USE_INSTANCING
	mvPosition = instanceMatrix * mvPosition;
#endif
mvPosition = modelViewMatrix * mvPosition;
gl_Position = projectionMatrix * mvPosition;`,TM=`#ifdef DITHERING
	gl_FragColor.rgb = dithering( gl_FragColor.rgb );
#endif`,AM=`#ifdef DITHERING
	vec3 dithering( vec3 color ) {
		float grid_position = rand( gl_FragCoord.xy );
		vec3 dither_shift_RGB = vec3( 0.25 / 255.0, -0.25 / 255.0, 0.25 / 255.0 );
		dither_shift_RGB = mix( 2.0 * dither_shift_RGB, -2.0 * dither_shift_RGB, grid_position );
		return color + dither_shift_RGB;
	}
#endif`,CM=`float roughnessFactor = roughness;
#ifdef USE_ROUGHNESSMAP
	vec4 texelRoughness = texture2D( roughnessMap, vRoughnessMapUv );
	roughnessFactor *= texelRoughness.g;
#endif`,RM=`#ifdef USE_ROUGHNESSMAP
	uniform sampler2D roughnessMap;
#endif`,PM=`#if NUM_SPOT_LIGHT_COORDS > 0
	varying vec4 vSpotLightCoord[ NUM_SPOT_LIGHT_COORDS ];
#endif
#if NUM_SPOT_LIGHT_MAPS > 0
	uniform sampler2D spotLightMap[ NUM_SPOT_LIGHT_MAPS ];
#endif
#ifdef USE_SHADOWMAP
	#if NUM_DIR_LIGHT_SHADOWS > 0
		uniform sampler2D directionalShadowMap[ NUM_DIR_LIGHT_SHADOWS ];
		varying vec4 vDirectionalShadowCoord[ NUM_DIR_LIGHT_SHADOWS ];
		struct DirectionalLightShadow {
			float shadowBias;
			float shadowNormalBias;
			float shadowRadius;
			vec2 shadowMapSize;
		};
		uniform DirectionalLightShadow directionalLightShadows[ NUM_DIR_LIGHT_SHADOWS ];
	#endif
	#if NUM_SPOT_LIGHT_SHADOWS > 0
		uniform sampler2D spotShadowMap[ NUM_SPOT_LIGHT_SHADOWS ];
		struct SpotLightShadow {
			float shadowBias;
			float shadowNormalBias;
			float shadowRadius;
			vec2 shadowMapSize;
		};
		uniform SpotLightShadow spotLightShadows[ NUM_SPOT_LIGHT_SHADOWS ];
	#endif
	#if NUM_POINT_LIGHT_SHADOWS > 0
		uniform sampler2D pointShadowMap[ NUM_POINT_LIGHT_SHADOWS ];
		varying vec4 vPointShadowCoord[ NUM_POINT_LIGHT_SHADOWS ];
		struct PointLightShadow {
			float shadowBias;
			float shadowNormalBias;
			float shadowRadius;
			vec2 shadowMapSize;
			float shadowCameraNear;
			float shadowCameraFar;
		};
		uniform PointLightShadow pointLightShadows[ NUM_POINT_LIGHT_SHADOWS ];
	#endif
	float texture2DCompare( sampler2D depths, vec2 uv, float compare ) {
		return step( compare, unpackRGBAToDepth( texture2D( depths, uv ) ) );
	}
	vec2 texture2DDistribution( sampler2D shadow, vec2 uv ) {
		return unpackRGBATo2Half( texture2D( shadow, uv ) );
	}
	float VSMShadow (sampler2D shadow, vec2 uv, float compare ){
		float occlusion = 1.0;
		vec2 distribution = texture2DDistribution( shadow, uv );
		float hard_shadow = step( compare , distribution.x );
		if (hard_shadow != 1.0 ) {
			float distance = compare - distribution.x ;
			float variance = max( 0.00000, distribution.y * distribution.y );
			float softness_probability = variance / (variance + distance * distance );			softness_probability = clamp( ( softness_probability - 0.3 ) / ( 0.95 - 0.3 ), 0.0, 1.0 );			occlusion = clamp( max( hard_shadow, softness_probability ), 0.0, 1.0 );
		}
		return occlusion;
	}
	float getShadow( sampler2D shadowMap, vec2 shadowMapSize, float shadowBias, float shadowRadius, vec4 shadowCoord ) {
		float shadow = 1.0;
		shadowCoord.xyz /= shadowCoord.w;
		shadowCoord.z += shadowBias;
		bool inFrustum = shadowCoord.x >= 0.0 && shadowCoord.x <= 1.0 && shadowCoord.y >= 0.0 && shadowCoord.y <= 1.0;
		bool frustumTest = inFrustum && shadowCoord.z <= 1.0;
		if ( frustumTest ) {
		#if defined( SHADOWMAP_TYPE_PCF )
			vec2 texelSize = vec2( 1.0 ) / shadowMapSize;
			float dx0 = - texelSize.x * shadowRadius;
			float dy0 = - texelSize.y * shadowRadius;
			float dx1 = + texelSize.x * shadowRadius;
			float dy1 = + texelSize.y * shadowRadius;
			float dx2 = dx0 / 2.0;
			float dy2 = dy0 / 2.0;
			float dx3 = dx1 / 2.0;
			float dy3 = dy1 / 2.0;
			shadow = (
				texture2DCompare( shadowMap, shadowCoord.xy + vec2( dx0, dy0 ), shadowCoord.z ) +
				texture2DCompare( shadowMap, shadowCoord.xy + vec2( 0.0, dy0 ), shadowCoord.z ) +
				texture2DCompare( shadowMap, shadowCoord.xy + vec2( dx1, dy0 ), shadowCoord.z ) +
				texture2DCompare( shadowMap, shadowCoord.xy + vec2( dx2, dy2 ), shadowCoord.z ) +
				texture2DCompare( shadowMap, shadowCoord.xy + vec2( 0.0, dy2 ), shadowCoord.z ) +
				texture2DCompare( shadowMap, shadowCoord.xy + vec2( dx3, dy2 ), shadowCoord.z ) +
				texture2DCompare( shadowMap, shadowCoord.xy + vec2( dx0, 0.0 ), shadowCoord.z ) +
				texture2DCompare( shadowMap, shadowCoord.xy + vec2( dx2, 0.0 ), shadowCoord.z ) +
				texture2DCompare( shadowMap, shadowCoord.xy, shadowCoord.z ) +
				texture2DCompare( shadowMap, shadowCoord.xy + vec2( dx3, 0.0 ), shadowCoord.z ) +
				texture2DCompare( shadowMap, shadowCoord.xy + vec2( dx1, 0.0 ), shadowCoord.z ) +
				texture2DCompare( shadowMap, shadowCoord.xy + vec2( dx2, dy3 ), shadowCoord.z ) +
				texture2DCompare( shadowMap, shadowCoord.xy + vec2( 0.0, dy3 ), shadowCoord.z ) +
				texture2DCompare( shadowMap, shadowCoord.xy + vec2( dx3, dy3 ), shadowCoord.z ) +
				texture2DCompare( shadowMap, shadowCoord.xy + vec2( dx0, dy1 ), shadowCoord.z ) +
				texture2DCompare( shadowMap, shadowCoord.xy + vec2( 0.0, dy1 ), shadowCoord.z ) +
				texture2DCompare( shadowMap, shadowCoord.xy + vec2( dx1, dy1 ), shadowCoord.z )
			) * ( 1.0 / 17.0 );
		#elif defined( SHADOWMAP_TYPE_PCF_SOFT )
			vec2 texelSize = vec2( 1.0 ) / shadowMapSize;
			float dx = texelSize.x;
			float dy = texelSize.y;
			vec2 uv = shadowCoord.xy;
			vec2 f = fract( uv * shadowMapSize + 0.5 );
			uv -= f * texelSize;
			shadow = (
				texture2DCompare( shadowMap, uv, shadowCoord.z ) +
				texture2DCompare( shadowMap, uv + vec2( dx, 0.0 ), shadowCoord.z ) +
				texture2DCompare( shadowMap, uv + vec2( 0.0, dy ), shadowCoord.z ) +
				texture2DCompare( shadowMap, uv + texelSize, shadowCoord.z ) +
				mix( texture2DCompare( shadowMap, uv + vec2( -dx, 0.0 ), shadowCoord.z ),
					 texture2DCompare( shadowMap, uv + vec2( 2.0 * dx, 0.0 ), shadowCoord.z ),
					 f.x ) +
				mix( texture2DCompare( shadowMap, uv + vec2( -dx, dy ), shadowCoord.z ),
					 texture2DCompare( shadowMap, uv + vec2( 2.0 * dx, dy ), shadowCoord.z ),
					 f.x ) +
				mix( texture2DCompare( shadowMap, uv + vec2( 0.0, -dy ), shadowCoord.z ),
					 texture2DCompare( shadowMap, uv + vec2( 0.0, 2.0 * dy ), shadowCoord.z ),
					 f.y ) +
				mix( texture2DCompare( shadowMap, uv + vec2( dx, -dy ), shadowCoord.z ),
					 texture2DCompare( shadowMap, uv + vec2( dx, 2.0 * dy ), shadowCoord.z ),
					 f.y ) +
				mix( mix( texture2DCompare( shadowMap, uv + vec2( -dx, -dy ), shadowCoord.z ),
						  texture2DCompare( shadowMap, uv + vec2( 2.0 * dx, -dy ), shadowCoord.z ),
						  f.x ),
					 mix( texture2DCompare( shadowMap, uv + vec2( -dx, 2.0 * dy ), shadowCoord.z ),
						  texture2DCompare( shadowMap, uv + vec2( 2.0 * dx, 2.0 * dy ), shadowCoord.z ),
						  f.x ),
					 f.y )
			) * ( 1.0 / 9.0 );
		#elif defined( SHADOWMAP_TYPE_VSM )
			shadow = VSMShadow( shadowMap, shadowCoord.xy, shadowCoord.z );
		#else
			shadow = texture2DCompare( shadowMap, shadowCoord.xy, shadowCoord.z );
		#endif
		}
		return shadow;
	}
	vec2 cubeToUV( vec3 v, float texelSizeY ) {
		vec3 absV = abs( v );
		float scaleToCube = 1.0 / max( absV.x, max( absV.y, absV.z ) );
		absV *= scaleToCube;
		v *= scaleToCube * ( 1.0 - 2.0 * texelSizeY );
		vec2 planar = v.xy;
		float almostATexel = 1.5 * texelSizeY;
		float almostOne = 1.0 - almostATexel;
		if ( absV.z >= almostOne ) {
			if ( v.z > 0.0 )
				planar.x = 4.0 - v.x;
		} else if ( absV.x >= almostOne ) {
			float signX = sign( v.x );
			planar.x = v.z * signX + 2.0 * signX;
		} else if ( absV.y >= almostOne ) {
			float signY = sign( v.y );
			planar.x = v.x + 2.0 * signY + 2.0;
			planar.y = v.z * signY - 2.0;
		}
		return vec2( 0.125, 0.25 ) * planar + vec2( 0.375, 0.75 );
	}
	float getPointShadow( sampler2D shadowMap, vec2 shadowMapSize, float shadowBias, float shadowRadius, vec4 shadowCoord, float shadowCameraNear, float shadowCameraFar ) {
		vec2 texelSize = vec2( 1.0 ) / ( shadowMapSize * vec2( 4.0, 2.0 ) );
		vec3 lightToPosition = shadowCoord.xyz;
		float dp = ( length( lightToPosition ) - shadowCameraNear ) / ( shadowCameraFar - shadowCameraNear );		dp += shadowBias;
		vec3 bd3D = normalize( lightToPosition );
		#if defined( SHADOWMAP_TYPE_PCF ) || defined( SHADOWMAP_TYPE_PCF_SOFT ) || defined( SHADOWMAP_TYPE_VSM )
			vec2 offset = vec2( - 1, 1 ) * shadowRadius * texelSize.y;
			return (
				texture2DCompare( shadowMap, cubeToUV( bd3D + offset.xyy, texelSize.y ), dp ) +
				texture2DCompare( shadowMap, cubeToUV( bd3D + offset.yyy, texelSize.y ), dp ) +
				texture2DCompare( shadowMap, cubeToUV( bd3D + offset.xyx, texelSize.y ), dp ) +
				texture2DCompare( shadowMap, cubeToUV( bd3D + offset.yyx, texelSize.y ), dp ) +
				texture2DCompare( shadowMap, cubeToUV( bd3D, texelSize.y ), dp ) +
				texture2DCompare( shadowMap, cubeToUV( bd3D + offset.xxy, texelSize.y ), dp ) +
				texture2DCompare( shadowMap, cubeToUV( bd3D + offset.yxy, texelSize.y ), dp ) +
				texture2DCompare( shadowMap, cubeToUV( bd3D + offset.xxx, texelSize.y ), dp ) +
				texture2DCompare( shadowMap, cubeToUV( bd3D + offset.yxx, texelSize.y ), dp )
			) * ( 1.0 / 9.0 );
		#else
			return texture2DCompare( shadowMap, cubeToUV( bd3D, texelSize.y ), dp );
		#endif
	}
#endif`,LM=`#if NUM_SPOT_LIGHT_COORDS > 0
	uniform mat4 spotLightMatrix[ NUM_SPOT_LIGHT_COORDS ];
	varying vec4 vSpotLightCoord[ NUM_SPOT_LIGHT_COORDS ];
#endif
#ifdef USE_SHADOWMAP
	#if NUM_DIR_LIGHT_SHADOWS > 0
		uniform mat4 directionalShadowMatrix[ NUM_DIR_LIGHT_SHADOWS ];
		varying vec4 vDirectionalShadowCoord[ NUM_DIR_LIGHT_SHADOWS ];
		struct DirectionalLightShadow {
			float shadowBias;
			float shadowNormalBias;
			float shadowRadius;
			vec2 shadowMapSize;
		};
		uniform DirectionalLightShadow directionalLightShadows[ NUM_DIR_LIGHT_SHADOWS ];
	#endif
	#if NUM_SPOT_LIGHT_SHADOWS > 0
		struct SpotLightShadow {
			float shadowBias;
			float shadowNormalBias;
			float shadowRadius;
			vec2 shadowMapSize;
		};
		uniform SpotLightShadow spotLightShadows[ NUM_SPOT_LIGHT_SHADOWS ];
	#endif
	#if NUM_POINT_LIGHT_SHADOWS > 0
		uniform mat4 pointShadowMatrix[ NUM_POINT_LIGHT_SHADOWS ];
		varying vec4 vPointShadowCoord[ NUM_POINT_LIGHT_SHADOWS ];
		struct PointLightShadow {
			float shadowBias;
			float shadowNormalBias;
			float shadowRadius;
			vec2 shadowMapSize;
			float shadowCameraNear;
			float shadowCameraFar;
		};
		uniform PointLightShadow pointLightShadows[ NUM_POINT_LIGHT_SHADOWS ];
	#endif
#endif`,IM=`#if ( defined( USE_SHADOWMAP ) && ( NUM_DIR_LIGHT_SHADOWS > 0 || NUM_POINT_LIGHT_SHADOWS > 0 ) ) || ( NUM_SPOT_LIGHT_COORDS > 0 )
	vec3 shadowWorldNormal = inverseTransformDirection( transformedNormal, viewMatrix );
	vec4 shadowWorldPosition;
#endif
#if defined( USE_SHADOWMAP )
	#if NUM_DIR_LIGHT_SHADOWS > 0
		#pragma unroll_loop_start
		for ( int i = 0; i < NUM_DIR_LIGHT_SHADOWS; i ++ ) {
			shadowWorldPosition = worldPosition + vec4( shadowWorldNormal * directionalLightShadows[ i ].shadowNormalBias, 0 );
			vDirectionalShadowCoord[ i ] = directionalShadowMatrix[ i ] * shadowWorldPosition;
		}
		#pragma unroll_loop_end
	#endif
	#if NUM_POINT_LIGHT_SHADOWS > 0
		#pragma unroll_loop_start
		for ( int i = 0; i < NUM_POINT_LIGHT_SHADOWS; i ++ ) {
			shadowWorldPosition = worldPosition + vec4( shadowWorldNormal * pointLightShadows[ i ].shadowNormalBias, 0 );
			vPointShadowCoord[ i ] = pointShadowMatrix[ i ] * shadowWorldPosition;
		}
		#pragma unroll_loop_end
	#endif
#endif
#if NUM_SPOT_LIGHT_COORDS > 0
	#pragma unroll_loop_start
	for ( int i = 0; i < NUM_SPOT_LIGHT_COORDS; i ++ ) {
		shadowWorldPosition = worldPosition;
		#if ( defined( USE_SHADOWMAP ) && UNROLLED_LOOP_INDEX < NUM_SPOT_LIGHT_SHADOWS )
			shadowWorldPosition.xyz += shadowWorldNormal * spotLightShadows[ i ].shadowNormalBias;
		#endif
		vSpotLightCoord[ i ] = spotLightMatrix[ i ] * shadowWorldPosition;
	}
	#pragma unroll_loop_end
#endif`,UM=`float getShadowMask() {
	float shadow = 1.0;
	#ifdef USE_SHADOWMAP
	#if NUM_DIR_LIGHT_SHADOWS > 0
	DirectionalLightShadow directionalLight;
	#pragma unroll_loop_start
	for ( int i = 0; i < NUM_DIR_LIGHT_SHADOWS; i ++ ) {
		directionalLight = directionalLightShadows[ i ];
		shadow *= receiveShadow ? getShadow( directionalShadowMap[ i ], directionalLight.shadowMapSize, directionalLight.shadowBias, directionalLight.shadowRadius, vDirectionalShadowCoord[ i ] ) : 1.0;
	}
	#pragma unroll_loop_end
	#endif
	#if NUM_SPOT_LIGHT_SHADOWS > 0
	SpotLightShadow spotLight;
	#pragma unroll_loop_start
	for ( int i = 0; i < NUM_SPOT_LIGHT_SHADOWS; i ++ ) {
		spotLight = spotLightShadows[ i ];
		shadow *= receiveShadow ? getShadow( spotShadowMap[ i ], spotLight.shadowMapSize, spotLight.shadowBias, spotLight.shadowRadius, vSpotLightCoord[ i ] ) : 1.0;
	}
	#pragma unroll_loop_end
	#endif
	#if NUM_POINT_LIGHT_SHADOWS > 0
	PointLightShadow pointLight;
	#pragma unroll_loop_start
	for ( int i = 0; i < NUM_POINT_LIGHT_SHADOWS; i ++ ) {
		pointLight = pointLightShadows[ i ];
		shadow *= receiveShadow ? getPointShadow( pointShadowMap[ i ], pointLight.shadowMapSize, pointLight.shadowBias, pointLight.shadowRadius, vPointShadowCoord[ i ], pointLight.shadowCameraNear, pointLight.shadowCameraFar ) : 1.0;
	}
	#pragma unroll_loop_end
	#endif
	#endif
	return shadow;
}`,NM=`#ifdef USE_SKINNING
	mat4 boneMatX = getBoneMatrix( skinIndex.x );
	mat4 boneMatY = getBoneMatrix( skinIndex.y );
	mat4 boneMatZ = getBoneMatrix( skinIndex.z );
	mat4 boneMatW = getBoneMatrix( skinIndex.w );
#endif`,DM=`#ifdef USE_SKINNING
	uniform mat4 bindMatrix;
	uniform mat4 bindMatrixInverse;
	uniform highp sampler2D boneTexture;
	mat4 getBoneMatrix( const in float i ) {
		int size = textureSize( boneTexture, 0 ).x;
		int j = int( i ) * 4;
		int x = j % size;
		int y = j / size;
		vec4 v1 = texelFetch( boneTexture, ivec2( x, y ), 0 );
		vec4 v2 = texelFetch( boneTexture, ivec2( x + 1, y ), 0 );
		vec4 v3 = texelFetch( boneTexture, ivec2( x + 2, y ), 0 );
		vec4 v4 = texelFetch( boneTexture, ivec2( x + 3, y ), 0 );
		return mat4( v1, v2, v3, v4 );
	}
#endif`,OM=`#ifdef USE_SKINNING
	vec4 skinVertex = bindMatrix * vec4( transformed, 1.0 );
	vec4 skinned = vec4( 0.0 );
	skinned += boneMatX * skinVertex * skinWeight.x;
	skinned += boneMatY * skinVertex * skinWeight.y;
	skinned += boneMatZ * skinVertex * skinWeight.z;
	skinned += boneMatW * skinVertex * skinWeight.w;
	transformed = ( bindMatrixInverse * skinned ).xyz;
#endif`,BM=`#ifdef USE_SKINNING
	mat4 skinMatrix = mat4( 0.0 );
	skinMatrix += skinWeight.x * boneMatX;
	skinMatrix += skinWeight.y * boneMatY;
	skinMatrix += skinWeight.z * boneMatZ;
	skinMatrix += skinWeight.w * boneMatW;
	skinMatrix = bindMatrixInverse * skinMatrix * bindMatrix;
	objectNormal = vec4( skinMatrix * vec4( objectNormal, 0.0 ) ).xyz;
	#ifdef USE_TANGENT
		objectTangent = vec4( skinMatrix * vec4( objectTangent, 0.0 ) ).xyz;
	#endif
#endif`,FM=`float specularStrength;
#ifdef USE_SPECULARMAP
	vec4 texelSpecular = texture2D( specularMap, vSpecularMapUv );
	specularStrength = texelSpecular.r;
#else
	specularStrength = 1.0;
#endif`,kM=`#ifdef USE_SPECULARMAP
	uniform sampler2D specularMap;
#endif`,zM=`#if defined( TONE_MAPPING )
	gl_FragColor.rgb = toneMapping( gl_FragColor.rgb );
#endif`,VM=`#ifndef saturate
#define saturate( a ) clamp( a, 0.0, 1.0 )
#endif
uniform float toneMappingExposure;
vec3 LinearToneMapping( vec3 color ) {
	return saturate( toneMappingExposure * color );
}
vec3 ReinhardToneMapping( vec3 color ) {
	color *= toneMappingExposure;
	return saturate( color / ( vec3( 1.0 ) + color ) );
}
vec3 OptimizedCineonToneMapping( vec3 color ) {
	color *= toneMappingExposure;
	color = max( vec3( 0.0 ), color - 0.004 );
	return pow( ( color * ( 6.2 * color + 0.5 ) ) / ( color * ( 6.2 * color + 1.7 ) + 0.06 ), vec3( 2.2 ) );
}
vec3 RRTAndODTFit( vec3 v ) {
	vec3 a = v * ( v + 0.0245786 ) - 0.000090537;
	vec3 b = v * ( 0.983729 * v + 0.4329510 ) + 0.238081;
	return a / b;
}
vec3 ACESFilmicToneMapping( vec3 color ) {
	const mat3 ACESInputMat = mat3(
		vec3( 0.59719, 0.07600, 0.02840 ),		vec3( 0.35458, 0.90834, 0.13383 ),
		vec3( 0.04823, 0.01566, 0.83777 )
	);
	const mat3 ACESOutputMat = mat3(
		vec3(  1.60475, -0.10208, -0.00327 ),		vec3( -0.53108,  1.10813, -0.07276 ),
		vec3( -0.07367, -0.00605,  1.07602 )
	);
	color *= toneMappingExposure / 0.6;
	color = ACESInputMat * color;
	color = RRTAndODTFit( color );
	color = ACESOutputMat * color;
	return saturate( color );
}
const mat3 LINEAR_REC2020_TO_LINEAR_SRGB = mat3(
	vec3( 1.6605, - 0.1246, - 0.0182 ),
	vec3( - 0.5876, 1.1329, - 0.1006 ),
	vec3( - 0.0728, - 0.0083, 1.1187 )
);
const mat3 LINEAR_SRGB_TO_LINEAR_REC2020 = mat3(
	vec3( 0.6274, 0.0691, 0.0164 ),
	vec3( 0.3293, 0.9195, 0.0880 ),
	vec3( 0.0433, 0.0113, 0.8956 )
);
vec3 agxDefaultContrastApprox( vec3 x ) {
	vec3 x2 = x * x;
	vec3 x4 = x2 * x2;
	return + 15.5 * x4 * x2
		- 40.14 * x4 * x
		+ 31.96 * x4
		- 6.868 * x2 * x
		+ 0.4298 * x2
		+ 0.1191 * x
		- 0.00232;
}
vec3 AgXToneMapping( vec3 color ) {
	const mat3 AgXInsetMatrix = mat3(
		vec3( 0.856627153315983, 0.137318972929847, 0.11189821299995 ),
		vec3( 0.0951212405381588, 0.761241990602591, 0.0767994186031903 ),
		vec3( 0.0482516061458583, 0.101439036467562, 0.811302368396859 )
	);
	const mat3 AgXOutsetMatrix = mat3(
		vec3( 1.1271005818144368, - 0.1413297634984383, - 0.14132976349843826 ),
		vec3( - 0.11060664309660323, 1.157823702216272, - 0.11060664309660294 ),
		vec3( - 0.016493938717834573, - 0.016493938717834257, 1.2519364065950405 )
	);
	const float AgxMinEv = - 12.47393;	const float AgxMaxEv = 4.026069;
	color = LINEAR_SRGB_TO_LINEAR_REC2020 * color;
	color *= toneMappingExposure;
	color = AgXInsetMatrix * color;
	color = max( color, 1e-10 );	color = log2( color );
	color = ( color - AgxMinEv ) / ( AgxMaxEv - AgxMinEv );
	color = clamp( color, 0.0, 1.0 );
	color = agxDefaultContrastApprox( color );
	color = AgXOutsetMatrix * color;
	color = pow( max( vec3( 0.0 ), color ), vec3( 2.2 ) );
	color = LINEAR_REC2020_TO_LINEAR_SRGB * color;
	return color;
}
vec3 CustomToneMapping( vec3 color ) { return color; }`,HM=`#ifdef USE_TRANSMISSION
	material.transmission = transmission;
	material.transmissionAlpha = 1.0;
	material.thickness = thickness;
	material.attenuationDistance = attenuationDistance;
	material.attenuationColor = attenuationColor;
	#ifdef USE_TRANSMISSIONMAP
		material.transmission *= texture2D( transmissionMap, vTransmissionMapUv ).r;
	#endif
	#ifdef USE_THICKNESSMAP
		material.thickness *= texture2D( thicknessMap, vThicknessMapUv ).g;
	#endif
	vec3 pos = vWorldPosition;
	vec3 v = normalize( cameraPosition - pos );
	vec3 n = inverseTransformDirection( normal, viewMatrix );
	vec4 transmitted = getIBLVolumeRefraction(
		n, v, material.roughness, material.diffuseColor, material.specularColor, material.specularF90,
		pos, modelMatrix, viewMatrix, projectionMatrix, material.ior, material.thickness,
		material.attenuationColor, material.attenuationDistance );
	material.transmissionAlpha = mix( material.transmissionAlpha, transmitted.a, material.transmission );
	totalDiffuse = mix( totalDiffuse, transmitted.rgb, material.transmission );
#endif`,GM=`#ifdef USE_TRANSMISSION
	uniform float transmission;
	uniform float thickness;
	uniform float attenuationDistance;
	uniform vec3 attenuationColor;
	#ifdef USE_TRANSMISSIONMAP
		uniform sampler2D transmissionMap;
	#endif
	#ifdef USE_THICKNESSMAP
		uniform sampler2D thicknessMap;
	#endif
	uniform vec2 transmissionSamplerSize;
	uniform sampler2D transmissionSamplerMap;
	uniform mat4 modelMatrix;
	uniform mat4 projectionMatrix;
	varying vec3 vWorldPosition;
	float w0( float a ) {
		return ( 1.0 / 6.0 ) * ( a * ( a * ( - a + 3.0 ) - 3.0 ) + 1.0 );
	}
	float w1( float a ) {
		return ( 1.0 / 6.0 ) * ( a *  a * ( 3.0 * a - 6.0 ) + 4.0 );
	}
	float w2( float a ){
		return ( 1.0 / 6.0 ) * ( a * ( a * ( - 3.0 * a + 3.0 ) + 3.0 ) + 1.0 );
	}
	float w3( float a ) {
		return ( 1.0 / 6.0 ) * ( a * a * a );
	}
	float g0( float a ) {
		return w0( a ) + w1( a );
	}
	float g1( float a ) {
		return w2( a ) + w3( a );
	}
	float h0( float a ) {
		return - 1.0 + w1( a ) / ( w0( a ) + w1( a ) );
	}
	float h1( float a ) {
		return 1.0 + w3( a ) / ( w2( a ) + w3( a ) );
	}
	vec4 bicubic( sampler2D tex, vec2 uv, vec4 texelSize, float lod ) {
		uv = uv * texelSize.zw + 0.5;
		vec2 iuv = floor( uv );
		vec2 fuv = fract( uv );
		float g0x = g0( fuv.x );
		float g1x = g1( fuv.x );
		float h0x = h0( fuv.x );
		float h1x = h1( fuv.x );
		float h0y = h0( fuv.y );
		float h1y = h1( fuv.y );
		vec2 p0 = ( vec2( iuv.x + h0x, iuv.y + h0y ) - 0.5 ) * texelSize.xy;
		vec2 p1 = ( vec2( iuv.x + h1x, iuv.y + h0y ) - 0.5 ) * texelSize.xy;
		vec2 p2 = ( vec2( iuv.x + h0x, iuv.y + h1y ) - 0.5 ) * texelSize.xy;
		vec2 p3 = ( vec2( iuv.x + h1x, iuv.y + h1y ) - 0.5 ) * texelSize.xy;
		return g0( fuv.y ) * ( g0x * textureLod( tex, p0, lod ) + g1x * textureLod( tex, p1, lod ) ) +
			g1( fuv.y ) * ( g0x * textureLod( tex, p2, lod ) + g1x * textureLod( tex, p3, lod ) );
	}
	vec4 textureBicubic( sampler2D sampler, vec2 uv, float lod ) {
		vec2 fLodSize = vec2( textureSize( sampler, int( lod ) ) );
		vec2 cLodSize = vec2( textureSize( sampler, int( lod + 1.0 ) ) );
		vec2 fLodSizeInv = 1.0 / fLodSize;
		vec2 cLodSizeInv = 1.0 / cLodSize;
		vec4 fSample = bicubic( sampler, uv, vec4( fLodSizeInv, fLodSize ), floor( lod ) );
		vec4 cSample = bicubic( sampler, uv, vec4( cLodSizeInv, cLodSize ), ceil( lod ) );
		return mix( fSample, cSample, fract( lod ) );
	}
	vec3 getVolumeTransmissionRay( const in vec3 n, const in vec3 v, const in float thickness, const in float ior, const in mat4 modelMatrix ) {
		vec3 refractionVector = refract( - v, normalize( n ), 1.0 / ior );
		vec3 modelScale;
		modelScale.x = length( vec3( modelMatrix[ 0 ].xyz ) );
		modelScale.y = length( vec3( modelMatrix[ 1 ].xyz ) );
		modelScale.z = length( vec3( modelMatrix[ 2 ].xyz ) );
		return normalize( refractionVector ) * thickness * modelScale;
	}
	float applyIorToRoughness( const in float roughness, const in float ior ) {
		return roughness * clamp( ior * 2.0 - 2.0, 0.0, 1.0 );
	}
	vec4 getTransmissionSample( const in vec2 fragCoord, const in float roughness, const in float ior ) {
		float lod = log2( transmissionSamplerSize.x ) * applyIorToRoughness( roughness, ior );
		return textureBicubic( transmissionSamplerMap, fragCoord.xy, lod );
	}
	vec3 volumeAttenuation( const in float transmissionDistance, const in vec3 attenuationColor, const in float attenuationDistance ) {
		if ( isinf( attenuationDistance ) ) {
			return vec3( 1.0 );
		} else {
			vec3 attenuationCoefficient = -log( attenuationColor ) / attenuationDistance;
			vec3 transmittance = exp( - attenuationCoefficient * transmissionDistance );			return transmittance;
		}
	}
	vec4 getIBLVolumeRefraction( const in vec3 n, const in vec3 v, const in float roughness, const in vec3 diffuseColor,
		const in vec3 specularColor, const in float specularF90, const in vec3 position, const in mat4 modelMatrix,
		const in mat4 viewMatrix, const in mat4 projMatrix, const in float ior, const in float thickness,
		const in vec3 attenuationColor, const in float attenuationDistance ) {
		vec3 transmissionRay = getVolumeTransmissionRay( n, v, thickness, ior, modelMatrix );
		vec3 refractedRayExit = position + transmissionRay;
		vec4 ndcPos = projMatrix * viewMatrix * vec4( refractedRayExit, 1.0 );
		vec2 refractionCoords = ndcPos.xy / ndcPos.w;
		refractionCoords += 1.0;
		refractionCoords /= 2.0;
		vec4 transmittedLight = getTransmissionSample( refractionCoords, roughness, ior );
		vec3 transmittance = diffuseColor * volumeAttenuation( length( transmissionRay ), attenuationColor, attenuationDistance );
		vec3 attenuatedColor = transmittance * transmittedLight.rgb;
		vec3 F = EnvironmentBRDF( n, v, specularColor, specularF90, roughness );
		float transmittanceFactor = ( transmittance.r + transmittance.g + transmittance.b ) / 3.0;
		return vec4( ( 1.0 - F ) * attenuatedColor, 1.0 - ( 1.0 - transmittedLight.a ) * transmittanceFactor );
	}
#endif`,WM=`#if defined( USE_UV ) || defined( USE_ANISOTROPY )
	varying vec2 vUv;
#endif
#ifdef USE_MAP
	varying vec2 vMapUv;
#endif
#ifdef USE_ALPHAMAP
	varying vec2 vAlphaMapUv;
#endif
#ifdef USE_LIGHTMAP
	varying vec2 vLightMapUv;
#endif
#ifdef USE_AOMAP
	varying vec2 vAoMapUv;
#endif
#ifdef USE_BUMPMAP
	varying vec2 vBumpMapUv;
#endif
#ifdef USE_NORMALMAP
	varying vec2 vNormalMapUv;
#endif
#ifdef USE_EMISSIVEMAP
	varying vec2 vEmissiveMapUv;
#endif
#ifdef USE_METALNESSMAP
	varying vec2 vMetalnessMapUv;
#endif
#ifdef USE_ROUGHNESSMAP
	varying vec2 vRoughnessMapUv;
#endif
#ifdef USE_ANISOTROPYMAP
	varying vec2 vAnisotropyMapUv;
#endif
#ifdef USE_CLEARCOATMAP
	varying vec2 vClearcoatMapUv;
#endif
#ifdef USE_CLEARCOAT_NORMALMAP
	varying vec2 vClearcoatNormalMapUv;
#endif
#ifdef USE_CLEARCOAT_ROUGHNESSMAP
	varying vec2 vClearcoatRoughnessMapUv;
#endif
#ifdef USE_IRIDESCENCEMAP
	varying vec2 vIridescenceMapUv;
#endif
#ifdef USE_IRIDESCENCE_THICKNESSMAP
	varying vec2 vIridescenceThicknessMapUv;
#endif
#ifdef USE_SHEEN_COLORMAP
	varying vec2 vSheenColorMapUv;
#endif
#ifdef USE_SHEEN_ROUGHNESSMAP
	varying vec2 vSheenRoughnessMapUv;
#endif
#ifdef USE_SPECULARMAP
	varying vec2 vSpecularMapUv;
#endif
#ifdef USE_SPECULAR_COLORMAP
	varying vec2 vSpecularColorMapUv;
#endif
#ifdef USE_SPECULAR_INTENSITYMAP
	varying vec2 vSpecularIntensityMapUv;
#endif
#ifdef USE_TRANSMISSIONMAP
	uniform mat3 transmissionMapTransform;
	varying vec2 vTransmissionMapUv;
#endif
#ifdef USE_THICKNESSMAP
	uniform mat3 thicknessMapTransform;
	varying vec2 vThicknessMapUv;
#endif`,qM=`#if defined( USE_UV ) || defined( USE_ANISOTROPY )
	varying vec2 vUv;
#endif
#ifdef USE_MAP
	uniform mat3 mapTransform;
	varying vec2 vMapUv;
#endif
#ifdef USE_ALPHAMAP
	uniform mat3 alphaMapTransform;
	varying vec2 vAlphaMapUv;
#endif
#ifdef USE_LIGHTMAP
	uniform mat3 lightMapTransform;
	varying vec2 vLightMapUv;
#endif
#ifdef USE_AOMAP
	uniform mat3 aoMapTransform;
	varying vec2 vAoMapUv;
#endif
#ifdef USE_BUMPMAP
	uniform mat3 bumpMapTransform;
	varying vec2 vBumpMapUv;
#endif
#ifdef USE_NORMALMAP
	uniform mat3 normalMapTransform;
	varying vec2 vNormalMapUv;
#endif
#ifdef USE_DISPLACEMENTMAP
	uniform mat3 displacementMapTransform;
	varying vec2 vDisplacementMapUv;
#endif
#ifdef USE_EMISSIVEMAP
	uniform mat3 emissiveMapTransform;
	varying vec2 vEmissiveMapUv;
#endif
#ifdef USE_METALNESSMAP
	uniform mat3 metalnessMapTransform;
	varying vec2 vMetalnessMapUv;
#endif
#ifdef USE_ROUGHNESSMAP
	uniform mat3 roughnessMapTransform;
	varying vec2 vRoughnessMapUv;
#endif
#ifdef USE_ANISOTROPYMAP
	uniform mat3 anisotropyMapTransform;
	varying vec2 vAnisotropyMapUv;
#endif
#ifdef USE_CLEARCOATMAP
	uniform mat3 clearcoatMapTransform;
	varying vec2 vClearcoatMapUv;
#endif
#ifdef USE_CLEARCOAT_NORMALMAP
	uniform mat3 clearcoatNormalMapTransform;
	varying vec2 vClearcoatNormalMapUv;
#endif
#ifdef USE_CLEARCOAT_ROUGHNESSMAP
	uniform mat3 clearcoatRoughnessMapTransform;
	varying vec2 vClearcoatRoughnessMapUv;
#endif
#ifdef USE_SHEEN_COLORMAP
	uniform mat3 sheenColorMapTransform;
	varying vec2 vSheenColorMapUv;
#endif
#ifdef USE_SHEEN_ROUGHNESSMAP
	uniform mat3 sheenRoughnessMapTransform;
	varying vec2 vSheenRoughnessMapUv;
#endif
#ifdef USE_IRIDESCENCEMAP
	uniform mat3 iridescenceMapTransform;
	varying vec2 vIridescenceMapUv;
#endif
#ifdef USE_IRIDESCENCE_THICKNESSMAP
	uniform mat3 iridescenceThicknessMapTransform;
	varying vec2 vIridescenceThicknessMapUv;
#endif
#ifdef USE_SPECULARMAP
	uniform mat3 specularMapTransform;
	varying vec2 vSpecularMapUv;
#endif
#ifdef USE_SPECULAR_COLORMAP
	uniform mat3 specularColorMapTransform;
	varying vec2 vSpecularColorMapUv;
#endif
#ifdef USE_SPECULAR_INTENSITYMAP
	uniform mat3 specularIntensityMapTransform;
	varying vec2 vSpecularIntensityMapUv;
#endif
#ifdef USE_TRANSMISSIONMAP
	uniform mat3 transmissionMapTransform;
	varying vec2 vTransmissionMapUv;
#endif
#ifdef USE_THICKNESSMAP
	uniform mat3 thicknessMapTransform;
	varying vec2 vThicknessMapUv;
#endif`,XM=`#if defined( USE_UV ) || defined( USE_ANISOTROPY )
	vUv = vec3( uv, 1 ).xy;
#endif
#ifdef USE_MAP
	vMapUv = ( mapTransform * vec3( MAP_UV, 1 ) ).xy;
#endif
#ifdef USE_ALPHAMAP
	vAlphaMapUv = ( alphaMapTransform * vec3( ALPHAMAP_UV, 1 ) ).xy;
#endif
#ifdef USE_LIGHTMAP
	vLightMapUv = ( lightMapTransform * vec3( LIGHTMAP_UV, 1 ) ).xy;
#endif
#ifdef USE_AOMAP
	vAoMapUv = ( aoMapTransform * vec3( AOMAP_UV, 1 ) ).xy;
#endif
#ifdef USE_BUMPMAP
	vBumpMapUv = ( bumpMapTransform * vec3( BUMPMAP_UV, 1 ) ).xy;
#endif
#ifdef USE_NORMALMAP
	vNormalMapUv = ( normalMapTransform * vec3( NORMALMAP_UV, 1 ) ).xy;
#endif
#ifdef USE_DISPLACEMENTMAP
	vDisplacementMapUv = ( displacementMapTransform * vec3( DISPLACEMENTMAP_UV, 1 ) ).xy;
#endif
#ifdef USE_EMISSIVEMAP
	vEmissiveMapUv = ( emissiveMapTransform * vec3( EMISSIVEMAP_UV, 1 ) ).xy;
#endif
#ifdef USE_METALNESSMAP
	vMetalnessMapUv = ( metalnessMapTransform * vec3( METALNESSMAP_UV, 1 ) ).xy;
#endif
#ifdef USE_ROUGHNESSMAP
	vRoughnessMapUv = ( roughnessMapTransform * vec3( ROUGHNESSMAP_UV, 1 ) ).xy;
#endif
#ifdef USE_ANISOTROPYMAP
	vAnisotropyMapUv = ( anisotropyMapTransform * vec3( ANISOTROPYMAP_UV, 1 ) ).xy;
#endif
#ifdef USE_CLEARCOATMAP
	vClearcoatMapUv = ( clearcoatMapTransform * vec3( CLEARCOATMAP_UV, 1 ) ).xy;
#endif
#ifdef USE_CLEARCOAT_NORMALMAP
	vClearcoatNormalMapUv = ( clearcoatNormalMapTransform * vec3( CLEARCOAT_NORMALMAP_UV, 1 ) ).xy;
#endif
#ifdef USE_CLEARCOAT_ROUGHNESSMAP
	vClearcoatRoughnessMapUv = ( clearcoatRoughnessMapTransform * vec3( CLEARCOAT_ROUGHNESSMAP_UV, 1 ) ).xy;
#endif
#ifdef USE_IRIDESCENCEMAP
	vIridescenceMapUv = ( iridescenceMapTransform * vec3( IRIDESCENCEMAP_UV, 1 ) ).xy;
#endif
#ifdef USE_IRIDESCENCE_THICKNESSMAP
	vIridescenceThicknessMapUv = ( iridescenceThicknessMapTransform * vec3( IRIDESCENCE_THICKNESSMAP_UV, 1 ) ).xy;
#endif
#ifdef USE_SHEEN_COLORMAP
	vSheenColorMapUv = ( sheenColorMapTransform * vec3( SHEEN_COLORMAP_UV, 1 ) ).xy;
#endif
#ifdef USE_SHEEN_ROUGHNESSMAP
	vSheenRoughnessMapUv = ( sheenRoughnessMapTransform * vec3( SHEEN_ROUGHNESSMAP_UV, 1 ) ).xy;
#endif
#ifdef USE_SPECULARMAP
	vSpecularMapUv = ( specularMapTransform * vec3( SPECULARMAP_UV, 1 ) ).xy;
#endif
#ifdef USE_SPECULAR_COLORMAP
	vSpecularColorMapUv = ( specularColorMapTransform * vec3( SPECULAR_COLORMAP_UV, 1 ) ).xy;
#endif
#ifdef USE_SPECULAR_INTENSITYMAP
	vSpecularIntensityMapUv = ( specularIntensityMapTransform * vec3( SPECULAR_INTENSITYMAP_UV, 1 ) ).xy;
#endif
#ifdef USE_TRANSMISSIONMAP
	vTransmissionMapUv = ( transmissionMapTransform * vec3( TRANSMISSIONMAP_UV, 1 ) ).xy;
#endif
#ifdef USE_THICKNESSMAP
	vThicknessMapUv = ( thicknessMapTransform * vec3( THICKNESSMAP_UV, 1 ) ).xy;
#endif`,YM=`#if defined( USE_ENVMAP ) || defined( DISTANCE ) || defined ( USE_SHADOWMAP ) || defined ( USE_TRANSMISSION ) || NUM_SPOT_LIGHT_COORDS > 0
	vec4 worldPosition = vec4( transformed, 1.0 );
	#ifdef USE_BATCHING
		worldPosition = batchingMatrix * worldPosition;
	#endif
	#ifdef USE_INSTANCING
		worldPosition = instanceMatrix * worldPosition;
	#endif
	worldPosition = modelMatrix * worldPosition;
#endif`,ZM=`varying vec2 vUv;
uniform mat3 uvTransform;
void main() {
	vUv = ( uvTransform * vec3( uv, 1 ) ).xy;
	gl_Position = vec4( position.xy, 1.0, 1.0 );
}`,JM=`uniform sampler2D t2D;
uniform float backgroundIntensity;
varying vec2 vUv;
void main() {
	vec4 texColor = texture2D( t2D, vUv );
	#ifdef DECODE_VIDEO_TEXTURE
		texColor = vec4( mix( pow( texColor.rgb * 0.9478672986 + vec3( 0.0521327014 ), vec3( 2.4 ) ), texColor.rgb * 0.0773993808, vec3( lessThanEqual( texColor.rgb, vec3( 0.04045 ) ) ) ), texColor.w );
	#endif
	texColor.rgb *= backgroundIntensity;
	gl_FragColor = texColor;
	#include <tonemapping_fragment>
	#include <colorspace_fragment>
}`,$M=`varying vec3 vWorldDirection;
#include <common>
void main() {
	vWorldDirection = transformDirection( position, modelMatrix );
	#include <begin_vertex>
	#include <project_vertex>
	gl_Position.z = gl_Position.w;
}`,KM=`#ifdef ENVMAP_TYPE_CUBE
	uniform samplerCube envMap;
#elif defined( ENVMAP_TYPE_CUBE_UV )
	uniform sampler2D envMap;
#endif
uniform float flipEnvMap;
uniform float backgroundBlurriness;
uniform float backgroundIntensity;
varying vec3 vWorldDirection;
#include <cube_uv_reflection_fragment>
void main() {
	#ifdef ENVMAP_TYPE_CUBE
		vec4 texColor = textureCube( envMap, vec3( flipEnvMap * vWorldDirection.x, vWorldDirection.yz ) );
	#elif defined( ENVMAP_TYPE_CUBE_UV )
		vec4 texColor = textureCubeUV( envMap, vWorldDirection, backgroundBlurriness );
	#else
		vec4 texColor = vec4( 0.0, 0.0, 0.0, 1.0 );
	#endif
	texColor.rgb *= backgroundIntensity;
	gl_FragColor = texColor;
	#include <tonemapping_fragment>
	#include <colorspace_fragment>
}`,jM=`varying vec3 vWorldDirection;
#include <common>
void main() {
	vWorldDirection = transformDirection( position, modelMatrix );
	#include <begin_vertex>
	#include <project_vertex>
	gl_Position.z = gl_Position.w;
}`,QM=`uniform samplerCube tCube;
uniform float tFlip;
uniform float opacity;
varying vec3 vWorldDirection;
void main() {
	vec4 texColor = textureCube( tCube, vec3( tFlip * vWorldDirection.x, vWorldDirection.yz ) );
	gl_FragColor = texColor;
	gl_FragColor.a *= opacity;
	#include <tonemapping_fragment>
	#include <colorspace_fragment>
}`,eS=`#include <common>
#include <batching_pars_vertex>
#include <uv_pars_vertex>
#include <displacementmap_pars_vertex>
#include <morphtarget_pars_vertex>
#include <skinning_pars_vertex>
#include <logdepthbuf_pars_vertex>
#include <clipping_planes_pars_vertex>
varying vec2 vHighPrecisionZW;
void main() {
	#include <uv_vertex>
	#include <batching_vertex>
	#include <skinbase_vertex>
	#ifdef USE_DISPLACEMENTMAP
		#include <beginnormal_vertex>
		#include <morphnormal_vertex>
		#include <skinnormal_vertex>
	#endif
	#include <begin_vertex>
	#include <morphtarget_vertex>
	#include <skinning_vertex>
	#include <displacementmap_vertex>
	#include <project_vertex>
	#include <logdepthbuf_vertex>
	#include <clipping_planes_vertex>
	vHighPrecisionZW = gl_Position.zw;
}`,tS=`#if DEPTH_PACKING == 3200
	uniform float opacity;
#endif
#include <common>
#include <packing>
#include <uv_pars_fragment>
#include <map_pars_fragment>
#include <alphamap_pars_fragment>
#include <alphatest_pars_fragment>
#include <alphahash_pars_fragment>
#include <logdepthbuf_pars_fragment>
#include <clipping_planes_pars_fragment>
varying vec2 vHighPrecisionZW;
void main() {
	#include <clipping_planes_fragment>
	vec4 diffuseColor = vec4( 1.0 );
	#if DEPTH_PACKING == 3200
		diffuseColor.a = opacity;
	#endif
	#include <map_fragment>
	#include <alphamap_fragment>
	#include <alphatest_fragment>
	#include <alphahash_fragment>
	#include <logdepthbuf_fragment>
	float fragCoordZ = 0.5 * vHighPrecisionZW[0] / vHighPrecisionZW[1] + 0.5;
	#if DEPTH_PACKING == 3200
		gl_FragColor = vec4( vec3( 1.0 - fragCoordZ ), opacity );
	#elif DEPTH_PACKING == 3201
		gl_FragColor = packDepthToRGBA( fragCoordZ );
	#endif
}`,nS=`#define DISTANCE
varying vec3 vWorldPosition;
#include <common>
#include <batching_pars_vertex>
#include <uv_pars_vertex>
#include <displacementmap_pars_vertex>
#include <morphtarget_pars_vertex>
#include <skinning_pars_vertex>
#include <clipping_planes_pars_vertex>
void main() {
	#include <uv_vertex>
	#include <batching_vertex>
	#include <skinbase_vertex>
	#ifdef USE_DISPLACEMENTMAP
		#include <beginnormal_vertex>
		#include <morphnormal_vertex>
		#include <skinnormal_vertex>
	#endif
	#include <begin_vertex>
	#include <morphtarget_vertex>
	#include <skinning_vertex>
	#include <displacementmap_vertex>
	#include <project_vertex>
	#include <worldpos_vertex>
	#include <clipping_planes_vertex>
	vWorldPosition = worldPosition.xyz;
}`,iS=`#define DISTANCE
uniform vec3 referencePosition;
uniform float nearDistance;
uniform float farDistance;
varying vec3 vWorldPosition;
#include <common>
#include <packing>
#include <uv_pars_fragment>
#include <map_pars_fragment>
#include <alphamap_pars_fragment>
#include <alphatest_pars_fragment>
#include <alphahash_pars_fragment>
#include <clipping_planes_pars_fragment>
void main () {
	#include <clipping_planes_fragment>
	vec4 diffuseColor = vec4( 1.0 );
	#include <map_fragment>
	#include <alphamap_fragment>
	#include <alphatest_fragment>
	#include <alphahash_fragment>
	float dist = length( vWorldPosition - referencePosition );
	dist = ( dist - nearDistance ) / ( farDistance - nearDistance );
	dist = saturate( dist );
	gl_FragColor = packDepthToRGBA( dist );
}`,sS=`varying vec3 vWorldDirection;
#include <common>
void main() {
	vWorldDirection = transformDirection( position, modelMatrix );
	#include <begin_vertex>
	#include <project_vertex>
}`,rS=`uniform sampler2D tEquirect;
varying vec3 vWorldDirection;
#include <common>
void main() {
	vec3 direction = normalize( vWorldDirection );
	vec2 sampleUV = equirectUv( direction );
	gl_FragColor = texture2D( tEquirect, sampleUV );
	#include <tonemapping_fragment>
	#include <colorspace_fragment>
}`,oS=`uniform float scale;
attribute float lineDistance;
varying float vLineDistance;
#include <common>
#include <uv_pars_vertex>
#include <color_pars_vertex>
#include <fog_pars_vertex>
#include <morphtarget_pars_vertex>
#include <logdepthbuf_pars_vertex>
#include <clipping_planes_pars_vertex>
void main() {
	vLineDistance = scale * lineDistance;
	#include <uv_vertex>
	#include <color_vertex>
	#include <morphcolor_vertex>
	#include <begin_vertex>
	#include <morphtarget_vertex>
	#include <project_vertex>
	#include <logdepthbuf_vertex>
	#include <clipping_planes_vertex>
	#include <fog_vertex>
}`,aS=`uniform vec3 diffuse;
uniform float opacity;
uniform float dashSize;
uniform float totalSize;
varying float vLineDistance;
#include <common>
#include <color_pars_fragment>
#include <uv_pars_fragment>
#include <map_pars_fragment>
#include <fog_pars_fragment>
#include <logdepthbuf_pars_fragment>
#include <clipping_planes_pars_fragment>
void main() {
	#include <clipping_planes_fragment>
	if ( mod( vLineDistance, totalSize ) > dashSize ) {
		discard;
	}
	vec3 outgoingLight = vec3( 0.0 );
	vec4 diffuseColor = vec4( diffuse, opacity );
	#include <logdepthbuf_fragment>
	#include <map_fragment>
	#include <color_fragment>
	outgoingLight = diffuseColor.rgb;
	#include <opaque_fragment>
	#include <tonemapping_fragment>
	#include <colorspace_fragment>
	#include <fog_fragment>
	#include <premultiplied_alpha_fragment>
}`,lS=`#include <common>
#include <batching_pars_vertex>
#include <uv_pars_vertex>
#include <envmap_pars_vertex>
#include <color_pars_vertex>
#include <fog_pars_vertex>
#include <morphtarget_pars_vertex>
#include <skinning_pars_vertex>
#include <logdepthbuf_pars_vertex>
#include <clipping_planes_pars_vertex>
void main() {
	#include <uv_vertex>
	#include <color_vertex>
	#include <morphcolor_vertex>
	#include <batching_vertex>
	#if defined ( USE_ENVMAP ) || defined ( USE_SKINNING )
		#include <beginnormal_vertex>
		#include <morphnormal_vertex>
		#include <skinbase_vertex>
		#include <skinnormal_vertex>
		#include <defaultnormal_vertex>
	#endif
	#include <begin_vertex>
	#include <morphtarget_vertex>
	#include <skinning_vertex>
	#include <project_vertex>
	#include <logdepthbuf_vertex>
	#include <clipping_planes_vertex>
	#include <worldpos_vertex>
	#include <envmap_vertex>
	#include <fog_vertex>
}`,cS=`uniform vec3 diffuse;
uniform float opacity;
#ifndef FLAT_SHADED
	varying vec3 vNormal;
#endif
#include <common>
#include <dithering_pars_fragment>
#include <color_pars_fragment>
#include <uv_pars_fragment>
#include <map_pars_fragment>
#include <alphamap_pars_fragment>
#include <alphatest_pars_fragment>
#include <alphahash_pars_fragment>
#include <aomap_pars_fragment>
#include <lightmap_pars_fragment>
#include <envmap_common_pars_fragment>
#include <envmap_pars_fragment>
#include <fog_pars_fragment>
#include <specularmap_pars_fragment>
#include <logdepthbuf_pars_fragment>
#include <clipping_planes_pars_fragment>
void main() {
	#include <clipping_planes_fragment>
	vec4 diffuseColor = vec4( diffuse, opacity );
	#include <logdepthbuf_fragment>
	#include <map_fragment>
	#include <color_fragment>
	#include <alphamap_fragment>
	#include <alphatest_fragment>
	#include <alphahash_fragment>
	#include <specularmap_fragment>
	ReflectedLight reflectedLight = ReflectedLight( vec3( 0.0 ), vec3( 0.0 ), vec3( 0.0 ), vec3( 0.0 ) );
	#ifdef USE_LIGHTMAP
		vec4 lightMapTexel = texture2D( lightMap, vLightMapUv );
		reflectedLight.indirectDiffuse += lightMapTexel.rgb * lightMapIntensity * RECIPROCAL_PI;
	#else
		reflectedLight.indirectDiffuse += vec3( 1.0 );
	#endif
	#include <aomap_fragment>
	reflectedLight.indirectDiffuse *= diffuseColor.rgb;
	vec3 outgoingLight = reflectedLight.indirectDiffuse;
	#include <envmap_fragment>
	#include <opaque_fragment>
	#include <tonemapping_fragment>
	#include <colorspace_fragment>
	#include <fog_fragment>
	#include <premultiplied_alpha_fragment>
	#include <dithering_fragment>
}`,hS=`#define LAMBERT
varying vec3 vViewPosition;
#include <common>
#include <batching_pars_vertex>
#include <uv_pars_vertex>
#include <displacementmap_pars_vertex>
#include <envmap_pars_vertex>
#include <color_pars_vertex>
#include <fog_pars_vertex>
#include <normal_pars_vertex>
#include <morphtarget_pars_vertex>
#include <skinning_pars_vertex>
#include <shadowmap_pars_vertex>
#include <logdepthbuf_pars_vertex>
#include <clipping_planes_pars_vertex>
void main() {
	#include <uv_vertex>
	#include <color_vertex>
	#include <morphcolor_vertex>
	#include <batching_vertex>
	#include <beginnormal_vertex>
	#include <morphnormal_vertex>
	#include <skinbase_vertex>
	#include <skinnormal_vertex>
	#include <defaultnormal_vertex>
	#include <normal_vertex>
	#include <begin_vertex>
	#include <morphtarget_vertex>
	#include <skinning_vertex>
	#include <displacementmap_vertex>
	#include <project_vertex>
	#include <logdepthbuf_vertex>
	#include <clipping_planes_vertex>
	vViewPosition = - mvPosition.xyz;
	#include <worldpos_vertex>
	#include <envmap_vertex>
	#include <shadowmap_vertex>
	#include <fog_vertex>
}`,uS=`#define LAMBERT
uniform vec3 diffuse;
uniform vec3 emissive;
uniform float opacity;
#include <common>
#include <packing>
#include <dithering_pars_fragment>
#include <color_pars_fragment>
#include <uv_pars_fragment>
#include <map_pars_fragment>
#include <alphamap_pars_fragment>
#include <alphatest_pars_fragment>
#include <alphahash_pars_fragment>
#include <aomap_pars_fragment>
#include <lightmap_pars_fragment>
#include <emissivemap_pars_fragment>
#include <envmap_common_pars_fragment>
#include <envmap_pars_fragment>
#include <fog_pars_fragment>
#include <bsdfs>
#include <lights_pars_begin>
#include <normal_pars_fragment>
#include <lights_lambert_pars_fragment>
#include <shadowmap_pars_fragment>
#include <bumpmap_pars_fragment>
#include <normalmap_pars_fragment>
#include <specularmap_pars_fragment>
#include <logdepthbuf_pars_fragment>
#include <clipping_planes_pars_fragment>
void main() {
	#include <clipping_planes_fragment>
	vec4 diffuseColor = vec4( diffuse, opacity );
	ReflectedLight reflectedLight = ReflectedLight( vec3( 0.0 ), vec3( 0.0 ), vec3( 0.0 ), vec3( 0.0 ) );
	vec3 totalEmissiveRadiance = emissive;
	#include <logdepthbuf_fragment>
	#include <map_fragment>
	#include <color_fragment>
	#include <alphamap_fragment>
	#include <alphatest_fragment>
	#include <alphahash_fragment>
	#include <specularmap_fragment>
	#include <normal_fragment_begin>
	#include <normal_fragment_maps>
	#include <emissivemap_fragment>
	#include <lights_lambert_fragment>
	#include <lights_fragment_begin>
	#include <lights_fragment_maps>
	#include <lights_fragment_end>
	#include <aomap_fragment>
	vec3 outgoingLight = reflectedLight.directDiffuse + reflectedLight.indirectDiffuse + totalEmissiveRadiance;
	#include <envmap_fragment>
	#include <opaque_fragment>
	#include <tonemapping_fragment>
	#include <colorspace_fragment>
	#include <fog_fragment>
	#include <premultiplied_alpha_fragment>
	#include <dithering_fragment>
}`,fS=`#define MATCAP
varying vec3 vViewPosition;
#include <common>
#include <batching_pars_vertex>
#include <uv_pars_vertex>
#include <color_pars_vertex>
#include <displacementmap_pars_vertex>
#include <fog_pars_vertex>
#include <normal_pars_vertex>
#include <morphtarget_pars_vertex>
#include <skinning_pars_vertex>
#include <logdepthbuf_pars_vertex>
#include <clipping_planes_pars_vertex>
void main() {
	#include <uv_vertex>
	#include <color_vertex>
	#include <morphcolor_vertex>
	#include <batching_vertex>
	#include <beginnormal_vertex>
	#include <morphnormal_vertex>
	#include <skinbase_vertex>
	#include <skinnormal_vertex>
	#include <defaultnormal_vertex>
	#include <normal_vertex>
	#include <begin_vertex>
	#include <morphtarget_vertex>
	#include <skinning_vertex>
	#include <displacementmap_vertex>
	#include <project_vertex>
	#include <logdepthbuf_vertex>
	#include <clipping_planes_vertex>
	#include <fog_vertex>
	vViewPosition = - mvPosition.xyz;
}`,dS=`#define MATCAP
uniform vec3 diffuse;
uniform float opacity;
uniform sampler2D matcap;
varying vec3 vViewPosition;
#include <common>
#include <dithering_pars_fragment>
#include <color_pars_fragment>
#include <uv_pars_fragment>
#include <map_pars_fragment>
#include <alphamap_pars_fragment>
#include <alphatest_pars_fragment>
#include <alphahash_pars_fragment>
#include <fog_pars_fragment>
#include <normal_pars_fragment>
#include <bumpmap_pars_fragment>
#include <normalmap_pars_fragment>
#include <logdepthbuf_pars_fragment>
#include <clipping_planes_pars_fragment>
void main() {
	#include <clipping_planes_fragment>
	vec4 diffuseColor = vec4( diffuse, opacity );
	#include <logdepthbuf_fragment>
	#include <map_fragment>
	#include <color_fragment>
	#include <alphamap_fragment>
	#include <alphatest_fragment>
	#include <alphahash_fragment>
	#include <normal_fragment_begin>
	#include <normal_fragment_maps>
	vec3 viewDir = normalize( vViewPosition );
	vec3 x = normalize( vec3( viewDir.z, 0.0, - viewDir.x ) );
	vec3 y = cross( viewDir, x );
	vec2 uv = vec2( dot( x, normal ), dot( y, normal ) ) * 0.495 + 0.5;
	#ifdef USE_MATCAP
		vec4 matcapColor = texture2D( matcap, uv );
	#else
		vec4 matcapColor = vec4( vec3( mix( 0.2, 0.8, uv.y ) ), 1.0 );
	#endif
	vec3 outgoingLight = diffuseColor.rgb * matcapColor.rgb;
	#include <opaque_fragment>
	#include <tonemapping_fragment>
	#include <colorspace_fragment>
	#include <fog_fragment>
	#include <premultiplied_alpha_fragment>
	#include <dithering_fragment>
}`,pS=`#define NORMAL
#if defined( FLAT_SHADED ) || defined( USE_BUMPMAP ) || defined( USE_NORMALMAP_TANGENTSPACE )
	varying vec3 vViewPosition;
#endif
#include <common>
#include <batching_pars_vertex>
#include <uv_pars_vertex>
#include <displacementmap_pars_vertex>
#include <normal_pars_vertex>
#include <morphtarget_pars_vertex>
#include <skinning_pars_vertex>
#include <logdepthbuf_pars_vertex>
#include <clipping_planes_pars_vertex>
void main() {
	#include <uv_vertex>
	#include <batching_vertex>
	#include <beginnormal_vertex>
	#include <morphnormal_vertex>
	#include <skinbase_vertex>
	#include <skinnormal_vertex>
	#include <defaultnormal_vertex>
	#include <normal_vertex>
	#include <begin_vertex>
	#include <morphtarget_vertex>
	#include <skinning_vertex>
	#include <displacementmap_vertex>
	#include <project_vertex>
	#include <logdepthbuf_vertex>
	#include <clipping_planes_vertex>
#if defined( FLAT_SHADED ) || defined( USE_BUMPMAP ) || defined( USE_NORMALMAP_TANGENTSPACE )
	vViewPosition = - mvPosition.xyz;
#endif
}`,mS=`#define NORMAL
uniform float opacity;
#if defined( FLAT_SHADED ) || defined( USE_BUMPMAP ) || defined( USE_NORMALMAP_TANGENTSPACE )
	varying vec3 vViewPosition;
#endif
#include <packing>
#include <uv_pars_fragment>
#include <normal_pars_fragment>
#include <bumpmap_pars_fragment>
#include <normalmap_pars_fragment>
#include <logdepthbuf_pars_fragment>
#include <clipping_planes_pars_fragment>
void main() {
	#include <clipping_planes_fragment>
	#include <logdepthbuf_fragment>
	#include <normal_fragment_begin>
	#include <normal_fragment_maps>
	gl_FragColor = vec4( packNormalToRGB( normal ), opacity );
	#ifdef OPAQUE
		gl_FragColor.a = 1.0;
	#endif
}`,gS=`#define PHONG
varying vec3 vViewPosition;
#include <common>
#include <batching_pars_vertex>
#include <uv_pars_vertex>
#include <displacementmap_pars_vertex>
#include <envmap_pars_vertex>
#include <color_pars_vertex>
#include <fog_pars_vertex>
#include <normal_pars_vertex>
#include <morphtarget_pars_vertex>
#include <skinning_pars_vertex>
#include <shadowmap_pars_vertex>
#include <logdepthbuf_pars_vertex>
#include <clipping_planes_pars_vertex>
void main() {
	#include <uv_vertex>
	#include <color_vertex>
	#include <morphcolor_vertex>
	#include <batching_vertex>
	#include <beginnormal_vertex>
	#include <morphnormal_vertex>
	#include <skinbase_vertex>
	#include <skinnormal_vertex>
	#include <defaultnormal_vertex>
	#include <normal_vertex>
	#include <begin_vertex>
	#include <morphtarget_vertex>
	#include <skinning_vertex>
	#include <displacementmap_vertex>
	#include <project_vertex>
	#include <logdepthbuf_vertex>
	#include <clipping_planes_vertex>
	vViewPosition = - mvPosition.xyz;
	#include <worldpos_vertex>
	#include <envmap_vertex>
	#include <shadowmap_vertex>
	#include <fog_vertex>
}`,_S=`#define PHONG
uniform vec3 diffuse;
uniform vec3 emissive;
uniform vec3 specular;
uniform float shininess;
uniform float opacity;
#include <common>
#include <packing>
#include <dithering_pars_fragment>
#include <color_pars_fragment>
#include <uv_pars_fragment>
#include <map_pars_fragment>
#include <alphamap_pars_fragment>
#include <alphatest_pars_fragment>
#include <alphahash_pars_fragment>
#include <aomap_pars_fragment>
#include <lightmap_pars_fragment>
#include <emissivemap_pars_fragment>
#include <envmap_common_pars_fragment>
#include <envmap_pars_fragment>
#include <fog_pars_fragment>
#include <bsdfs>
#include <lights_pars_begin>
#include <normal_pars_fragment>
#include <lights_phong_pars_fragment>
#include <shadowmap_pars_fragment>
#include <bumpmap_pars_fragment>
#include <normalmap_pars_fragment>
#include <specularmap_pars_fragment>
#include <logdepthbuf_pars_fragment>
#include <clipping_planes_pars_fragment>
void main() {
	#include <clipping_planes_fragment>
	vec4 diffuseColor = vec4( diffuse, opacity );
	ReflectedLight reflectedLight = ReflectedLight( vec3( 0.0 ), vec3( 0.0 ), vec3( 0.0 ), vec3( 0.0 ) );
	vec3 totalEmissiveRadiance = emissive;
	#include <logdepthbuf_fragment>
	#include <map_fragment>
	#include <color_fragment>
	#include <alphamap_fragment>
	#include <alphatest_fragment>
	#include <alphahash_fragment>
	#include <specularmap_fragment>
	#include <normal_fragment_begin>
	#include <normal_fragment_maps>
	#include <emissivemap_fragment>
	#include <lights_phong_fragment>
	#include <lights_fragment_begin>
	#include <lights_fragment_maps>
	#include <lights_fragment_end>
	#include <aomap_fragment>
	vec3 outgoingLight = reflectedLight.directDiffuse + reflectedLight.indirectDiffuse + reflectedLight.directSpecular + reflectedLight.indirectSpecular + totalEmissiveRadiance;
	#include <envmap_fragment>
	#include <opaque_fragment>
	#include <tonemapping_fragment>
	#include <colorspace_fragment>
	#include <fog_fragment>
	#include <premultiplied_alpha_fragment>
	#include <dithering_fragment>
}`,yS=`#define STANDARD
varying vec3 vViewPosition;
#ifdef USE_TRANSMISSION
	varying vec3 vWorldPosition;
#endif
#include <common>
#include <batching_pars_vertex>
#include <uv_pars_vertex>
#include <displacementmap_pars_vertex>
#include <color_pars_vertex>
#include <fog_pars_vertex>
#include <normal_pars_vertex>
#include <morphtarget_pars_vertex>
#include <skinning_pars_vertex>
#include <shadowmap_pars_vertex>
#include <logdepthbuf_pars_vertex>
#include <clipping_planes_pars_vertex>
void main() {
	#include <uv_vertex>
	#include <color_vertex>
	#include <morphcolor_vertex>
	#include <batching_vertex>
	#include <beginnormal_vertex>
	#include <morphnormal_vertex>
	#include <skinbase_vertex>
	#include <skinnormal_vertex>
	#include <defaultnormal_vertex>
	#include <normal_vertex>
	#include <begin_vertex>
	#include <morphtarget_vertex>
	#include <skinning_vertex>
	#include <displacementmap_vertex>
	#include <project_vertex>
	#include <logdepthbuf_vertex>
	#include <clipping_planes_vertex>
	vViewPosition = - mvPosition.xyz;
	#include <worldpos_vertex>
	#include <shadowmap_vertex>
	#include <fog_vertex>
#ifdef USE_TRANSMISSION
	vWorldPosition = worldPosition.xyz;
#endif
}`,xS=`#define STANDARD
#ifdef PHYSICAL
	#define IOR
	#define USE_SPECULAR
#endif
uniform vec3 diffuse;
uniform vec3 emissive;
uniform float roughness;
uniform float metalness;
uniform float opacity;
#ifdef IOR
	uniform float ior;
#endif
#ifdef USE_SPECULAR
	uniform float specularIntensity;
	uniform vec3 specularColor;
	#ifdef USE_SPECULAR_COLORMAP
		uniform sampler2D specularColorMap;
	#endif
	#ifdef USE_SPECULAR_INTENSITYMAP
		uniform sampler2D specularIntensityMap;
	#endif
#endif
#ifdef USE_CLEARCOAT
	uniform float clearcoat;
	uniform float clearcoatRoughness;
#endif
#ifdef USE_IRIDESCENCE
	uniform float iridescence;
	uniform float iridescenceIOR;
	uniform float iridescenceThicknessMinimum;
	uniform float iridescenceThicknessMaximum;
#endif
#ifdef USE_SHEEN
	uniform vec3 sheenColor;
	uniform float sheenRoughness;
	#ifdef USE_SHEEN_COLORMAP
		uniform sampler2D sheenColorMap;
	#endif
	#ifdef USE_SHEEN_ROUGHNESSMAP
		uniform sampler2D sheenRoughnessMap;
	#endif
#endif
#ifdef USE_ANISOTROPY
	uniform vec2 anisotropyVector;
	#ifdef USE_ANISOTROPYMAP
		uniform sampler2D anisotropyMap;
	#endif
#endif
varying vec3 vViewPosition;
#include <common>
#include <packing>
#include <dithering_pars_fragment>
#include <color_pars_fragment>
#include <uv_pars_fragment>
#include <map_pars_fragment>
#include <alphamap_pars_fragment>
#include <alphatest_pars_fragment>
#include <alphahash_pars_fragment>
#include <aomap_pars_fragment>
#include <lightmap_pars_fragment>
#include <emissivemap_pars_fragment>
#include <iridescence_fragment>
#include <cube_uv_reflection_fragment>
#include <envmap_common_pars_fragment>
#include <envmap_physical_pars_fragment>
#include <fog_pars_fragment>
#include <lights_pars_begin>
#include <normal_pars_fragment>
#include <lights_physical_pars_fragment>
#include <transmission_pars_fragment>
#include <shadowmap_pars_fragment>
#include <bumpmap_pars_fragment>
#include <normalmap_pars_fragment>
#include <clearcoat_pars_fragment>
#include <iridescence_pars_fragment>
#include <roughnessmap_pars_fragment>
#include <metalnessmap_pars_fragment>
#include <logdepthbuf_pars_fragment>
#include <clipping_planes_pars_fragment>
void main() {
	#include <clipping_planes_fragment>
	vec4 diffuseColor = vec4( diffuse, opacity );
	ReflectedLight reflectedLight = ReflectedLight( vec3( 0.0 ), vec3( 0.0 ), vec3( 0.0 ), vec3( 0.0 ) );
	vec3 totalEmissiveRadiance = emissive;
	#include <logdepthbuf_fragment>
	#include <map_fragment>
	#include <color_fragment>
	#include <alphamap_fragment>
	#include <alphatest_fragment>
	#include <alphahash_fragment>
	#include <roughnessmap_fragment>
	#include <metalnessmap_fragment>
	#include <normal_fragment_begin>
	#include <normal_fragment_maps>
	#include <clearcoat_normal_fragment_begin>
	#include <clearcoat_normal_fragment_maps>
	#include <emissivemap_fragment>
	#include <lights_physical_fragment>
	#include <lights_fragment_begin>
	#include <lights_fragment_maps>
	#include <lights_fragment_end>
	#include <aomap_fragment>
	vec3 totalDiffuse = reflectedLight.directDiffuse + reflectedLight.indirectDiffuse;
	vec3 totalSpecular = reflectedLight.directSpecular + reflectedLight.indirectSpecular;
	#include <transmission_fragment>
	vec3 outgoingLight = totalDiffuse + totalSpecular + totalEmissiveRadiance;
	#ifdef USE_SHEEN
		float sheenEnergyComp = 1.0 - 0.157 * max3( material.sheenColor );
		outgoingLight = outgoingLight * sheenEnergyComp + sheenSpecularDirect + sheenSpecularIndirect;
	#endif
	#ifdef USE_CLEARCOAT
		float dotNVcc = saturate( dot( geometryClearcoatNormal, geometryViewDir ) );
		vec3 Fcc = F_Schlick( material.clearcoatF0, material.clearcoatF90, dotNVcc );
		outgoingLight = outgoingLight * ( 1.0 - material.clearcoat * Fcc ) + ( clearcoatSpecularDirect + clearcoatSpecularIndirect ) * material.clearcoat;
	#endif
	#include <opaque_fragment>
	#include <tonemapping_fragment>
	#include <colorspace_fragment>
	#include <fog_fragment>
	#include <premultiplied_alpha_fragment>
	#include <dithering_fragment>
}`,vS=`#define TOON
varying vec3 vViewPosition;
#include <common>
#include <batching_pars_vertex>
#include <uv_pars_vertex>
#include <displacementmap_pars_vertex>
#include <color_pars_vertex>
#include <fog_pars_vertex>
#include <normal_pars_vertex>
#include <morphtarget_pars_vertex>
#include <skinning_pars_vertex>
#include <shadowmap_pars_vertex>
#include <logdepthbuf_pars_vertex>
#include <clipping_planes_pars_vertex>
void main() {
	#include <uv_vertex>
	#include <color_vertex>
	#include <morphcolor_vertex>
	#include <batching_vertex>
	#include <beginnormal_vertex>
	#include <morphnormal_vertex>
	#include <skinbase_vertex>
	#include <skinnormal_vertex>
	#include <defaultnormal_vertex>
	#include <normal_vertex>
	#include <begin_vertex>
	#include <morphtarget_vertex>
	#include <skinning_vertex>
	#include <displacementmap_vertex>
	#include <project_vertex>
	#include <logdepthbuf_vertex>
	#include <clipping_planes_vertex>
	vViewPosition = - mvPosition.xyz;
	#include <worldpos_vertex>
	#include <shadowmap_vertex>
	#include <fog_vertex>
}`,MS=`#define TOON
uniform vec3 diffuse;
uniform vec3 emissive;
uniform float opacity;
#include <common>
#include <packing>
#include <dithering_pars_fragment>
#include <color_pars_fragment>
#include <uv_pars_fragment>
#include <map_pars_fragment>
#include <alphamap_pars_fragment>
#include <alphatest_pars_fragment>
#include <alphahash_pars_fragment>
#include <aomap_pars_fragment>
#include <lightmap_pars_fragment>
#include <emissivemap_pars_fragment>
#include <gradientmap_pars_fragment>
#include <fog_pars_fragment>
#include <bsdfs>
#include <lights_pars_begin>
#include <normal_pars_fragment>
#include <lights_toon_pars_fragment>
#include <shadowmap_pars_fragment>
#include <bumpmap_pars_fragment>
#include <normalmap_pars_fragment>
#include <logdepthbuf_pars_fragment>
#include <clipping_planes_pars_fragment>
void main() {
	#include <clipping_planes_fragment>
	vec4 diffuseColor = vec4( diffuse, opacity );
	ReflectedLight reflectedLight = ReflectedLight( vec3( 0.0 ), vec3( 0.0 ), vec3( 0.0 ), vec3( 0.0 ) );
	vec3 totalEmissiveRadiance = emissive;
	#include <logdepthbuf_fragment>
	#include <map_fragment>
	#include <color_fragment>
	#include <alphamap_fragment>
	#include <alphatest_fragment>
	#include <alphahash_fragment>
	#include <normal_fragment_begin>
	#include <normal_fragment_maps>
	#include <emissivemap_fragment>
	#include <lights_toon_fragment>
	#include <lights_fragment_begin>
	#include <lights_fragment_maps>
	#include <lights_fragment_end>
	#include <aomap_fragment>
	vec3 outgoingLight = reflectedLight.directDiffuse + reflectedLight.indirectDiffuse + totalEmissiveRadiance;
	#include <opaque_fragment>
	#include <tonemapping_fragment>
	#include <colorspace_fragment>
	#include <fog_fragment>
	#include <premultiplied_alpha_fragment>
	#include <dithering_fragment>
}`,SS=`uniform float size;
uniform float scale;
#include <common>
#include <color_pars_vertex>
#include <fog_pars_vertex>
#include <morphtarget_pars_vertex>
#include <logdepthbuf_pars_vertex>
#include <clipping_planes_pars_vertex>
#ifdef USE_POINTS_UV
	varying vec2 vUv;
	uniform mat3 uvTransform;
#endif
void main() {
	#ifdef USE_POINTS_UV
		vUv = ( uvTransform * vec3( uv, 1 ) ).xy;
	#endif
	#include <color_vertex>
	#include <morphcolor_vertex>
	#include <begin_vertex>
	#include <morphtarget_vertex>
	#include <project_vertex>
	gl_PointSize = size;
	#ifdef USE_SIZEATTENUATION
		bool isPerspective = isPerspectiveMatrix( projectionMatrix );
		if ( isPerspective ) gl_PointSize *= ( scale / - mvPosition.z );
	#endif
	#include <logdepthbuf_vertex>
	#include <clipping_planes_vertex>
	#include <worldpos_vertex>
	#include <fog_vertex>
}`,wS=`uniform vec3 diffuse;
uniform float opacity;
#include <common>
#include <color_pars_fragment>
#include <map_particle_pars_fragment>
#include <alphatest_pars_fragment>
#include <alphahash_pars_fragment>
#include <fog_pars_fragment>
#include <logdepthbuf_pars_fragment>
#include <clipping_planes_pars_fragment>
void main() {
	#include <clipping_planes_fragment>
	vec3 outgoingLight = vec3( 0.0 );
	vec4 diffuseColor = vec4( diffuse, opacity );
	#include <logdepthbuf_fragment>
	#include <map_particle_fragment>
	#include <color_fragment>
	#include <alphatest_fragment>
	#include <alphahash_fragment>
	outgoingLight = diffuseColor.rgb;
	#include <opaque_fragment>
	#include <tonemapping_fragment>
	#include <colorspace_fragment>
	#include <fog_fragment>
	#include <premultiplied_alpha_fragment>
}`,ES=`#include <common>
#include <batching_pars_vertex>
#include <fog_pars_vertex>
#include <morphtarget_pars_vertex>
#include <skinning_pars_vertex>
#include <logdepthbuf_pars_vertex>
#include <shadowmap_pars_vertex>
void main() {
	#include <batching_vertex>
	#include <beginnormal_vertex>
	#include <morphnormal_vertex>
	#include <skinbase_vertex>
	#include <skinnormal_vertex>
	#include <defaultnormal_vertex>
	#include <begin_vertex>
	#include <morphtarget_vertex>
	#include <skinning_vertex>
	#include <project_vertex>
	#include <logdepthbuf_vertex>
	#include <worldpos_vertex>
	#include <shadowmap_vertex>
	#include <fog_vertex>
}`,bS=`uniform vec3 color;
uniform float opacity;
#include <common>
#include <packing>
#include <fog_pars_fragment>
#include <bsdfs>
#include <lights_pars_begin>
#include <logdepthbuf_pars_fragment>
#include <shadowmap_pars_fragment>
#include <shadowmask_pars_fragment>
void main() {
	#include <logdepthbuf_fragment>
	gl_FragColor = vec4( color, opacity * ( 1.0 - getShadowMask() ) );
	#include <tonemapping_fragment>
	#include <colorspace_fragment>
	#include <fog_fragment>
}`,TS=`uniform float rotation;
uniform vec2 center;
#include <common>
#include <uv_pars_vertex>
#include <fog_pars_vertex>
#include <logdepthbuf_pars_vertex>
#include <clipping_planes_pars_vertex>
void main() {
	#include <uv_vertex>
	vec4 mvPosition = modelViewMatrix * vec4( 0.0, 0.0, 0.0, 1.0 );
	vec2 scale;
	scale.x = length( vec3( modelMatrix[ 0 ].x, modelMatrix[ 0 ].y, modelMatrix[ 0 ].z ) );
	scale.y = length( vec3( modelMatrix[ 1 ].x, modelMatrix[ 1 ].y, modelMatrix[ 1 ].z ) );
	#ifndef USE_SIZEATTENUATION
		bool isPerspective = isPerspectiveMatrix( projectionMatrix );
		if ( isPerspective ) scale *= - mvPosition.z;
	#endif
	vec2 alignedPosition = ( position.xy - ( center - vec2( 0.5 ) ) ) * scale;
	vec2 rotatedPosition;
	rotatedPosition.x = cos( rotation ) * alignedPosition.x - sin( rotation ) * alignedPosition.y;
	rotatedPosition.y = sin( rotation ) * alignedPosition.x + cos( rotation ) * alignedPosition.y;
	mvPosition.xy += rotatedPosition;
	gl_Position = projectionMatrix * mvPosition;
	#include <logdepthbuf_vertex>
	#include <clipping_planes_vertex>
	#include <fog_vertex>
}`,AS=`uniform vec3 diffuse;
uniform float opacity;
#include <common>
#include <uv_pars_fragment>
#include <map_pars_fragment>
#include <alphamap_pars_fragment>
#include <alphatest_pars_fragment>
#include <alphahash_pars_fragment>
#include <fog_pars_fragment>
#include <logdepthbuf_pars_fragment>
#include <clipping_planes_pars_fragment>
void main() {
	#include <clipping_planes_fragment>
	vec3 outgoingLight = vec3( 0.0 );
	vec4 diffuseColor = vec4( diffuse, opacity );
	#include <logdepthbuf_fragment>
	#include <map_fragment>
	#include <alphamap_fragment>
	#include <alphatest_fragment>
	#include <alphahash_fragment>
	outgoingLight = diffuseColor.rgb;
	#include <opaque_fragment>
	#include <tonemapping_fragment>
	#include <colorspace_fragment>
	#include <fog_fragment>
}`,Ie={alphahash_fragment:Jv,alphahash_pars_fragment:$v,alphamap_fragment:Kv,alphamap_pars_fragment:jv,alphatest_fragment:Qv,alphatest_pars_fragment:e1,aomap_fragment:t1,aomap_pars_fragment:n1,batching_pars_vertex:i1,batching_vertex:s1,begin_vertex:r1,beginnormal_vertex:o1,bsdfs:a1,iridescence_fragment:l1,bumpmap_pars_fragment:c1,clipping_planes_fragment:h1,clipping_planes_pars_fragment:u1,clipping_planes_pars_vertex:f1,clipping_planes_vertex:d1,color_fragment:p1,color_pars_fragment:m1,color_pars_vertex:g1,color_vertex:_1,common:y1,cube_uv_reflection_fragment:x1,defaultnormal_vertex:v1,displacementmap_pars_vertex:M1,displacementmap_vertex:S1,emissivemap_fragment:w1,emissivemap_pars_fragment:E1,colorspace_fragment:b1,colorspace_pars_fragment:T1,envmap_fragment:A1,envmap_common_pars_fragment:C1,envmap_pars_fragment:R1,envmap_pars_vertex:P1,envmap_physical_pars_fragment:H1,envmap_vertex:L1,fog_vertex:I1,fog_pars_vertex:U1,fog_fragment:N1,fog_pars_fragment:D1,gradientmap_pars_fragment:O1,lightmap_fragment:B1,lightmap_pars_fragment:F1,lights_lambert_fragment:k1,lights_lambert_pars_fragment:z1,lights_pars_begin:V1,lights_toon_fragment:G1,lights_toon_pars_fragment:W1,lights_phong_fragment:q1,lights_phong_pars_fragment:X1,lights_physical_fragment:Y1,lights_physical_pars_fragment:Z1,lights_fragment_begin:J1,lights_fragment_maps:$1,lights_fragment_end:K1,logdepthbuf_fragment:j1,logdepthbuf_pars_fragment:Q1,logdepthbuf_pars_vertex:eM,logdepthbuf_vertex:tM,map_fragment:nM,map_pars_fragment:iM,map_particle_fragment:sM,map_particle_pars_fragment:rM,metalnessmap_fragment:oM,metalnessmap_pars_fragment:aM,morphcolor_vertex:lM,morphnormal_vertex:cM,morphtarget_pars_vertex:hM,morphtarget_vertex:uM,normal_fragment_begin:fM,normal_fragment_maps:dM,normal_pars_fragment:pM,normal_pars_vertex:mM,normal_vertex:gM,normalmap_pars_fragment:_M,clearcoat_normal_fragment_begin:yM,clearcoat_normal_fragment_maps:xM,clearcoat_pars_fragment:vM,iridescence_pars_fragment:MM,opaque_fragment:SM,packing:wM,premultiplied_alpha_fragment:EM,project_vertex:bM,dithering_fragment:TM,dithering_pars_fragment:AM,roughnessmap_fragment:CM,roughnessmap_pars_fragment:RM,shadowmap_pars_fragment:PM,shadowmap_pars_vertex:LM,shadowmap_vertex:IM,shadowmask_pars_fragment:UM,skinbase_vertex:NM,skinning_pars_vertex:DM,skinning_vertex:OM,skinnormal_vertex:BM,specularmap_fragment:FM,specularmap_pars_fragment:kM,tonemapping_fragment:zM,tonemapping_pars_fragment:VM,transmission_fragment:HM,transmission_pars_fragment:GM,uv_pars_fragment:WM,uv_pars_vertex:qM,uv_vertex:XM,worldpos_vertex:YM,background_vert:ZM,background_frag:JM,backgroundCube_vert:$M,backgroundCube_frag:KM,cube_vert:jM,cube_frag:QM,depth_vert:eS,depth_frag:tS,distanceRGBA_vert:nS,distanceRGBA_frag:iS,equirect_vert:sS,equirect_frag:rS,linedashed_vert:oS,linedashed_frag:aS,meshbasic_vert:lS,meshbasic_frag:cS,meshlambert_vert:hS,meshlambert_frag:uS,meshmatcap_vert:fS,meshmatcap_frag:dS,meshnormal_vert:pS,meshnormal_frag:mS,meshphong_vert:gS,meshphong_frag:_S,meshphysical_vert:yS,meshphysical_frag:xS,meshtoon_vert:vS,meshtoon_frag:MS,points_vert:SS,points_frag:wS,shadow_vert:ES,shadow_frag:bS,sprite_vert:TS,sprite_frag:AS},te={common:{diffuse:{value:new We(16777215)},opacity:{value:1},map:{value:null},mapTransform:{value:new Fe},alphaMap:{value:null},alphaMapTransform:{value:new Fe},alphaTest:{value:0}},specularmap:{specularMap:{value:null},specularMapTransform:{value:new Fe}},envmap:{envMap:{value:null},flipEnvMap:{value:-1},reflectivity:{value:1},ior:{value:1.5},refractionRatio:{value:.98}},aomap:{aoMap:{value:null},aoMapIntensity:{value:1},aoMapTransform:{value:new Fe}},lightmap:{lightMap:{value:null},lightMapIntensity:{value:1},lightMapTransform:{value:new Fe}},bumpmap:{bumpMap:{value:null},bumpMapTransform:{value:new Fe},bumpScale:{value:1}},normalmap:{normalMap:{value:null},normalMapTransform:{value:new Fe},normalScale:{value:new Ze(1,1)}},displacementmap:{displacementMap:{value:null},displacementMapTransform:{value:new Fe},displacementScale:{value:1},displacementBias:{value:0}},emissivemap:{emissiveMap:{value:null},emissiveMapTransform:{value:new Fe}},metalnessmap:{metalnessMap:{value:null},metalnessMapTransform:{value:new Fe}},roughnessmap:{roughnessMap:{value:null},roughnessMapTransform:{value:new Fe}},gradientmap:{gradientMap:{value:null}},fog:{fogDensity:{value:25e-5},fogNear:{value:1},fogFar:{value:2e3},fogColor:{value:new We(16777215)}},lights:{ambientLightColor:{value:[]},lightProbe:{value:[]},directionalLights:{value:[],properties:{direction:{},color:{}}},directionalLightShadows:{value:[],properties:{shadowBias:{},shadowNormalBias:{},shadowRadius:{},shadowMapSize:{}}},directionalShadowMap:{value:[]},directionalShadowMatrix:{value:[]},spotLights:{value:[],properties:{color:{},position:{},direction:{},distance:{},coneCos:{},penumbraCos:{},decay:{}}},spotLightShadows:{value:[],properties:{shadowBias:{},shadowNormalBias:{},shadowRadius:{},shadowMapSize:{}}},spotLightMap:{value:[]},spotShadowMap:{value:[]},spotLightMatrix:{value:[]},pointLights:{value:[],properties:{color:{},position:{},decay:{},distance:{}}},pointLightShadows:{value:[],properties:{shadowBias:{},shadowNormalBias:{},shadowRadius:{},shadowMapSize:{},shadowCameraNear:{},shadowCameraFar:{}}},pointShadowMap:{value:[]},pointShadowMatrix:{value:[]},hemisphereLights:{value:[],properties:{direction:{},skyColor:{},groundColor:{}}},rectAreaLights:{value:[],properties:{color:{},position:{},width:{},height:{}}},ltc_1:{value:null},ltc_2:{value:null}},points:{diffuse:{value:new We(16777215)},opacity:{value:1},size:{value:1},scale:{value:1},map:{value:null},alphaMap:{value:null},alphaMapTransform:{value:new Fe},alphaTest:{value:0},uvTransform:{value:new Fe}},sprite:{diffuse:{value:new We(16777215)},opacity:{value:1},center:{value:new Ze(.5,.5)},rotation:{value:0},map:{value:null},mapTransform:{value:new Fe},alphaMap:{value:null},alphaMapTransform:{value:new Fe},alphaTest:{value:0}}},pn={basic:{uniforms:Pt([te.common,te.specularmap,te.envmap,te.aomap,te.lightmap,te.fog]),vertexShader:Ie.meshbasic_vert,fragmentShader:Ie.meshbasic_frag},lambert:{uniforms:Pt([te.common,te.specularmap,te.envmap,te.aomap,te.lightmap,te.emissivemap,te.bumpmap,te.normalmap,te.displacementmap,te.fog,te.lights,{emissive:{value:new We(0)}}]),vertexShader:Ie.meshlambert_vert,fragmentShader:Ie.meshlambert_frag},phong:{uniforms:Pt([te.common,te.specularmap,te.envmap,te.aomap,te.lightmap,te.emissivemap,te.bumpmap,te.normalmap,te.displacementmap,te.fog,te.lights,{emissive:{value:new We(0)},specular:{value:new We(1118481)},shininess:{value:30}}]),vertexShader:Ie.meshphong_vert,fragmentShader:Ie.meshphong_frag},standard:{uniforms:Pt([te.common,te.envmap,te.aomap,te.lightmap,te.emissivemap,te.bumpmap,te.normalmap,te.displacementmap,te.roughnessmap,te.metalnessmap,te.fog,te.lights,{emissive:{value:new We(0)},roughness:{value:1},metalness:{value:0},envMapIntensity:{value:1}}]),vertexShader:Ie.meshphysical_vert,fragmentShader:Ie.meshphysical_frag},toon:{uniforms:Pt([te.common,te.aomap,te.lightmap,te.emissivemap,te.bumpmap,te.normalmap,te.displacementmap,te.gradientmap,te.fog,te.lights,{emissive:{value:new We(0)}}]),vertexShader:Ie.meshtoon_vert,fragmentShader:Ie.meshtoon_frag},matcap:{uniforms:Pt([te.common,te.bumpmap,te.normalmap,te.displacementmap,te.fog,{matcap:{value:null}}]),vertexShader:Ie.meshmatcap_vert,fragmentShader:Ie.meshmatcap_frag},points:{uniforms:Pt([te.points,te.fog]),vertexShader:Ie.points_vert,fragmentShader:Ie.points_frag},dashed:{uniforms:Pt([te.common,te.fog,{scale:{value:1},dashSize:{value:1},totalSize:{value:2}}]),vertexShader:Ie.linedashed_vert,fragmentShader:Ie.linedashed_frag},depth:{uniforms:Pt([te.common,te.displacementmap]),vertexShader:Ie.depth_vert,fragmentShader:Ie.depth_frag},normal:{uniforms:Pt([te.common,te.bumpmap,te.normalmap,te.displacementmap,{opacity:{value:1}}]),vertexShader:Ie.meshnormal_vert,fragmentShader:Ie.meshnormal_frag},sprite:{uniforms:Pt([te.sprite,te.fog]),vertexShader:Ie.sprite_vert,fragmentShader:Ie.sprite_frag},background:{uniforms:{uvTransform:{value:new Fe},t2D:{value:null},backgroundIntensity:{value:1}},vertexShader:Ie.background_vert,fragmentShader:Ie.background_frag},backgroundCube:{uniforms:{envMap:{value:null},flipEnvMap:{value:-1},backgroundBlurriness:{value:0},backgroundIntensity:{value:1}},vertexShader:Ie.backgroundCube_vert,fragmentShader:Ie.backgroundCube_frag},cube:{uniforms:{tCube:{value:null},tFlip:{value:-1},opacity:{value:1}},vertexShader:Ie.cube_vert,fragmentShader:Ie.cube_frag},equirect:{uniforms:{tEquirect:{value:null}},vertexShader:Ie.equirect_vert,fragmentShader:Ie.equirect_frag},distanceRGBA:{uniforms:Pt([te.common,te.displacementmap,{referencePosition:{value:new R},nearDistance:{value:1},farDistance:{value:1e3}}]),vertexShader:Ie.distanceRGBA_vert,fragmentShader:Ie.distanceRGBA_frag},shadow:{uniforms:Pt([te.lights,te.fog,{color:{value:new We(0)},opacity:{value:1}}]),vertexShader:Ie.shadow_vert,fragmentShader:Ie.shadow_frag}};pn.physical={uniforms:Pt([pn.standard.uniforms,{clearcoat:{value:0},clearcoatMap:{value:null},clearcoatMapTransform:{value:new Fe},clearcoatNormalMap:{value:null},clearcoatNormalMapTransform:{value:new Fe},clearcoatNormalScale:{value:new Ze(1,1)},clearcoatRoughness:{value:0},clearcoatRoughnessMap:{value:null},clearcoatRoughnessMapTransform:{value:new Fe},iridescence:{value:0},iridescenceMap:{value:null},iridescenceMapTransform:{value:new Fe},iridescenceIOR:{value:1.3},iridescenceThicknessMinimum:{value:100},iridescenceThicknessMaximum:{value:400},iridescenceThicknessMap:{value:null},iridescenceThicknessMapTransform:{value:new Fe},sheen:{value:0},sheenColor:{value:new We(0)},sheenColorMap:{value:null},sheenColorMapTransform:{value:new Fe},sheenRoughness:{value:1},sheenRoughnessMap:{value:null},sheenRoughnessMapTransform:{value:new Fe},transmission:{value:0},transmissionMap:{value:null},transmissionMapTransform:{value:new Fe},transmissionSamplerSize:{value:new Ze},transmissionSamplerMap:{value:null},thickness:{value:0},thicknessMap:{value:null},thicknessMapTransform:{value:new Fe},attenuationDistance:{value:0},attenuationColor:{value:new We(0)},specularColor:{value:new We(1,1,1)},specularColorMap:{value:null},specularColorMapTransform:{value:new Fe},specularIntensity:{value:1},specularIntensityMap:{value:null},specularIntensityMapTransform:{value:new Fe},anisotropyVector:{value:new Ze},anisotropyMap:{value:null},anisotropyMapTransform:{value:new Fe}}]),vertexShader:Ie.meshphysical_vert,fragmentShader:Ie.meshphysical_frag};var No={r:0,b:0,g:0};function CS(n,e,t,i,s,r,o){let a=new We(0),l=r===!0?0:1,c,h,u=null,f=0,d=null;function g(m,p){let E=!1,x=p.isScene===!0?p.background:null;x&&x.isTexture&&(x=(p.backgroundBlurriness>0?t:e).get(x)),x===null?_(a,l):x&&x.isColor&&(_(x,1),E=!0);let b=n.xr.getEnvironmentBlendMode();b==="additive"?i.buffers.color.setClear(0,0,0,1,o):b==="alpha-blend"&&i.buffers.color.setClear(0,0,0,0,o),(n.autoClear||E)&&n.clear(n.autoClearColor,n.autoClearDepth,n.autoClearStencil),x&&(x.isCubeTexture||x.mapping===sa)?(h===void 0&&(h=new mn(new Er(1,1,1),new Fn({name:"BackgroundCubeMaterial",uniforms:Ns(pn.backgroundCube.uniforms),vertexShader:pn.backgroundCube.vertexShader,fragmentShader:pn.backgroundCube.fragmentShader,side:Bt,depthTest:!1,depthWrite:!1,fog:!1})),h.geometry.deleteAttribute("normal"),h.geometry.deleteAttribute("uv"),h.onBeforeRender=function(P,A,T){this.matrixWorld.copyPosition(T.matrixWorld)},Object.defineProperty(h.material,"envMap",{get:function(){return this.uniforms.envMap.value}}),s.update(h)),h.material.uniforms.envMap.value=x,h.material.uniforms.flipEnvMap.value=x.isCubeTexture&&x.isRenderTargetTexture===!1?-1:1,h.material.uniforms.backgroundBlurriness.value=p.backgroundBlurriness,h.material.uniforms.backgroundIntensity.value=p.backgroundIntensity,h.material.toneMapped=Ye.getTransfer(x.colorSpace)!==et,(u!==x||f!==x.version||d!==n.toneMapping)&&(h.material.needsUpdate=!0,u=x,f=x.version,d=n.toneMapping),h.layers.enableAll(),m.unshift(h,h.geometry,h.material,0,0,null)):x&&x.isTexture&&(c===void 0&&(c=new mn(new Cc(2,2),new Fn({name:"BackgroundMaterial",uniforms:Ns(pn.background.uniforms),vertexShader:pn.background.vertexShader,fragmentShader:pn.background.fragmentShader,side:oi,depthTest:!1,depthWrite:!1,fog:!1})),c.geometry.deleteAttribute("normal"),Object.defineProperty(c.material,"map",{get:function(){return this.uniforms.t2D.value}}),s.update(c)),c.material.uniforms.t2D.value=x,c.material.uniforms.backgroundIntensity.value=p.backgroundIntensity,c.material.toneMapped=Ye.getTransfer(x.colorSpace)!==et,x.matrixAutoUpdate===!0&&x.updateMatrix(),c.material.uniforms.uvTransform.value.copy(x.matrix),(u!==x||f!==x.version||d!==n.toneMapping)&&(c.material.needsUpdate=!0,u=x,f=x.version,d=n.toneMapping),c.layers.enableAll(),m.unshift(c,c.geometry,c.material,0,0,null))}function _(m,p){m.getRGB(No,Rm(n)),i.buffers.color.setClear(No.r,No.g,No.b,p,o)}return{getClearColor:function(){return a},setClearColor:function(m,p=1){a.set(m),l=p,_(a,l)},getClearAlpha:function(){return l},setClearAlpha:function(m){l=m,_(a,l)},render:g}}function RS(n,e,t,i){let s=n.getParameter(n.MAX_VERTEX_ATTRIBS),r=i.isWebGL2?null:e.get("OES_vertex_array_object"),o=i.isWebGL2||r!==null,a={},l=m(null),c=l,h=!1;function u(L,B,V,q,G){let H=!1;if(o){let $=_(q,V,B);c!==$&&(c=$,d(c.object)),H=p(L,q,V,G),H&&E(L,q,V,G)}else{let $=B.wireframe===!0;(c.geometry!==q.id||c.program!==V.id||c.wireframe!==$)&&(c.geometry=q.id,c.program=V.id,c.wireframe=$,H=!0)}G!==null&&t.update(G,n.ELEMENT_ARRAY_BUFFER),(H||h)&&(h=!1,W(L,B,V,q),G!==null&&n.bindBuffer(n.ELEMENT_ARRAY_BUFFER,t.get(G).buffer))}function f(){return i.isWebGL2?n.createVertexArray():r.createVertexArrayOES()}function d(L){return i.isWebGL2?n.bindVertexArray(L):r.bindVertexArrayOES(L)}function g(L){return i.isWebGL2?n.deleteVertexArray(L):r.deleteVertexArrayOES(L)}function _(L,B,V){let q=V.wireframe===!0,G=a[L.id];G===void 0&&(G={},a[L.id]=G);let H=G[B.id];H===void 0&&(H={},G[B.id]=H);let $=H[q];return $===void 0&&($=m(f()),H[q]=$),$}function m(L){let B=[],V=[],q=[];for(let G=0;G<s;G++)B[G]=0,V[G]=0,q[G]=0;return{geometry:null,program:null,wireframe:!1,newAttributes:B,enabledAttributes:V,attributeDivisors:q,object:L,attributes:{},index:null}}function p(L,B,V,q){let G=c.attributes,H=B.attributes,$=0,Q=V.getAttributes();for(let ce in Q)if(Q[ce].location>=0){let X=G[ce],ae=H[ce];if(ae===void 0&&(ce==="instanceMatrix"&&L.instanceMatrix&&(ae=L.instanceMatrix),ce==="instanceColor"&&L.instanceColor&&(ae=L.instanceColor)),X===void 0||X.attribute!==ae||ae&&X.data!==ae.data)return!0;$++}return c.attributesNum!==$||c.index!==q}function E(L,B,V,q){let G={},H=B.attributes,$=0,Q=V.getAttributes();for(let ce in Q)if(Q[ce].location>=0){let X=H[ce];X===void 0&&(ce==="instanceMatrix"&&L.instanceMatrix&&(X=L.instanceMatrix),ce==="instanceColor"&&L.instanceColor&&(X=L.instanceColor));let ae={};ae.attribute=X,X&&X.data&&(ae.data=X.data),G[ce]=ae,$++}c.attributes=G,c.attributesNum=$,c.index=q}function x(){let L=c.newAttributes;for(let B=0,V=L.length;B<V;B++)L[B]=0}function b(L){P(L,0)}function P(L,B){let V=c.newAttributes,q=c.enabledAttributes,G=c.attributeDivisors;V[L]=1,q[L]===0&&(n.enableVertexAttribArray(L),q[L]=1),G[L]!==B&&((i.isWebGL2?n:e.get("ANGLE_instanced_arrays"))[i.isWebGL2?"vertexAttribDivisor":"vertexAttribDivisorANGLE"](L,B),G[L]=B)}function A(){let L=c.newAttributes,B=c.enabledAttributes;for(let V=0,q=B.length;V<q;V++)B[V]!==L[V]&&(n.disableVertexAttribArray(V),B[V]=0)}function T(L,B,V,q,G,H,$){$===!0?n.vertexAttribIPointer(L,B,V,G,H):n.vertexAttribPointer(L,B,V,q,G,H)}function W(L,B,V,q){if(i.isWebGL2===!1&&(L.isInstancedMesh||q.isInstancedBufferGeometry)&&e.get("ANGLE_instanced_arrays")===null)return;x();let G=q.attributes,H=V.getAttributes(),$=B.defaultAttributeValues;for(let Q in H){let ce=H[Q];if(ce.location>=0){let z=G[Q];if(z===void 0&&(Q==="instanceMatrix"&&L.instanceMatrix&&(z=L.instanceMatrix),Q==="instanceColor"&&L.instanceColor&&(z=L.instanceColor)),z!==void 0){let X=z.normalized,ae=z.itemSize,ge=t.get(z);if(ge===void 0)continue;let me=ge.buffer,Ce=ge.type,Pe=ge.bytesPerElement,Se=i.isWebGL2===!0&&(Ce===n.INT||Ce===n.UNSIGNED_INT||z.gpuType===ym);if(z.isInterleavedBufferAttribute){let He=z.data,U=He.stride,Tt=z.offset;if(He.isInstancedInterleavedBuffer){for(let ye=0;ye<ce.locationSize;ye++)P(ce.location+ye,He.meshPerAttribute);L.isInstancedMesh!==!0&&q._maxInstanceCount===void 0&&(q._maxInstanceCount=He.meshPerAttribute*He.count)}else for(let ye=0;ye<ce.locationSize;ye++)b(ce.location+ye);n.bindBuffer(n.ARRAY_BUFFER,me);for(let ye=0;ye<ce.locationSize;ye++)T(ce.location+ye,ae/ce.locationSize,Ce,X,U*Pe,(Tt+ae/ce.locationSize*ye)*Pe,Se)}else{if(z.isInstancedBufferAttribute){for(let He=0;He<ce.locationSize;He++)P(ce.location+He,z.meshPerAttribute);L.isInstancedMesh!==!0&&q._maxInstanceCount===void 0&&(q._maxInstanceCount=z.meshPerAttribute*z.count)}else for(let He=0;He<ce.locationSize;He++)b(ce.location+He);n.bindBuffer(n.ARRAY_BUFFER,me);for(let He=0;He<ce.locationSize;He++)T(ce.location+He,ae/ce.locationSize,Ce,X,ae*Pe,ae/ce.locationSize*He*Pe,Se)}}else if($!==void 0){let X=$[Q];if(X!==void 0)switch(X.length){case 2:n.vertexAttrib2fv(ce.location,X);break;case 3:n.vertexAttrib3fv(ce.location,X);break;case 4:n.vertexAttrib4fv(ce.location,X);break;default:n.vertexAttrib1fv(ce.location,X)}}}}A()}function M(){Z();for(let L in a){let B=a[L];for(let V in B){let q=B[V];for(let G in q)g(q[G].object),delete q[G];delete B[V]}delete a[L]}}function w(L){if(a[L.id]===void 0)return;let B=a[L.id];for(let V in B){let q=B[V];for(let G in q)g(q[G].object),delete q[G];delete B[V]}delete a[L.id]}function k(L){for(let B in a){let V=a[B];if(V[L.id]===void 0)continue;let q=V[L.id];for(let G in q)g(q[G].object),delete q[G];delete V[L.id]}}function Z(){ne(),h=!0,c!==l&&(c=l,d(c.object))}function ne(){l.geometry=null,l.program=null,l.wireframe=!1}return{setup:u,reset:Z,resetDefaultState:ne,dispose:M,releaseStatesOfGeometry:w,releaseStatesOfProgram:k,initAttributes:x,enableAttribute:b,disableUnusedAttributes:A}}function PS(n,e,t,i){let s=i.isWebGL2,r;function o(h){r=h}function a(h,u){n.drawArrays(r,h,u),t.update(u,r,1)}function l(h,u,f){if(f===0)return;let d,g;if(s)d=n,g="drawArraysInstanced";else if(d=e.get("ANGLE_instanced_arrays"),g="drawArraysInstancedANGLE",d===null){console.error("THREE.WebGLBufferRenderer: using THREE.InstancedBufferGeometry but hardware does not support extension ANGLE_instanced_arrays.");return}d[g](r,h,u,f),t.update(u,r,f)}function c(h,u,f){if(f===0)return;let d=e.get("WEBGL_multi_draw");if(d===null)for(let g=0;g<f;g++)this.render(h[g],u[g]);else{d.multiDrawArraysWEBGL(r,h,0,u,0,f);let g=0;for(let _=0;_<f;_++)g+=u[_];t.update(g,r,1)}}this.setMode=o,this.render=a,this.renderInstances=l,this.renderMultiDraw=c}function LS(n,e,t){let i;function s(){if(i!==void 0)return i;if(e.has("EXT_texture_filter_anisotropic")===!0){let T=e.get("EXT_texture_filter_anisotropic");i=n.getParameter(T.MAX_TEXTURE_MAX_ANISOTROPY_EXT)}else i=0;return i}function r(T){if(T==="highp"){if(n.getShaderPrecisionFormat(n.VERTEX_SHADER,n.HIGH_FLOAT).precision>0&&n.getShaderPrecisionFormat(n.FRAGMENT_SHADER,n.HIGH_FLOAT).precision>0)return"highp";T="mediump"}return T==="mediump"&&n.getShaderPrecisionFormat(n.VERTEX_SHADER,n.MEDIUM_FLOAT).precision>0&&n.getShaderPrecisionFormat(n.FRAGMENT_SHADER,n.MEDIUM_FLOAT).precision>0?"mediump":"lowp"}let o=typeof WebGL2RenderingContext<"u"&&n.constructor.name==="WebGL2RenderingContext",a=t.precision!==void 0?t.precision:"highp",l=r(a);l!==a&&(console.warn("THREE.WebGLRenderer:",a,"not supported, using",l,"instead."),a=l);let c=o||e.has("WEBGL_draw_buffers"),h=t.logarithmicDepthBuffer===!0,u=n.getParameter(n.MAX_TEXTURE_IMAGE_UNITS),f=n.getParameter(n.MAX_VERTEX_TEXTURE_IMAGE_UNITS),d=n.getParameter(n.MAX_TEXTURE_SIZE),g=n.getParameter(n.MAX_CUBE_MAP_TEXTURE_SIZE),_=n.getParameter(n.MAX_VERTEX_ATTRIBS),m=n.getParameter(n.MAX_VERTEX_UNIFORM_VECTORS),p=n.getParameter(n.MAX_VARYING_VECTORS),E=n.getParameter(n.MAX_FRAGMENT_UNIFORM_VECTORS),x=f>0,b=o||e.has("OES_texture_float"),P=x&&b,A=o?n.getParameter(n.MAX_SAMPLES):0;return{isWebGL2:o,drawBuffers:c,getMaxAnisotropy:s,getMaxPrecision:r,precision:a,logarithmicDepthBuffer:h,maxTextures:u,maxVertexTextures:f,maxTextureSize:d,maxCubemapSize:g,maxAttributes:_,maxVertexUniforms:m,maxVaryings:p,maxFragmentUniforms:E,vertexTextures:x,floatFragmentTextures:b,floatVertexTextures:P,maxSamples:A}}function IS(n){let e=this,t=null,i=0,s=!1,r=!1,o=new In,a=new Fe,l={value:null,needsUpdate:!1};this.uniform=l,this.numPlanes=0,this.numIntersection=0,this.init=function(u,f){let d=u.length!==0||f||i!==0||s;return s=f,i=u.length,d},this.beginShadows=function(){r=!0,h(null)},this.endShadows=function(){r=!1},this.setGlobalState=function(u,f){t=h(u,f,0)},this.setState=function(u,f,d){let g=u.clippingPlanes,_=u.clipIntersection,m=u.clipShadows,p=n.get(u);if(!s||g===null||g.length===0||r&&!m)r?h(null):c();else{let E=r?0:i,x=E*4,b=p.clippingState||null;l.value=b,b=h(g,f,x,d);for(let P=0;P!==x;++P)b[P]=t[P];p.clippingState=b,this.numIntersection=_?this.numPlanes:0,this.numPlanes+=E}};function c(){l.value!==t&&(l.value=t,l.needsUpdate=i>0),e.numPlanes=i,e.numIntersection=0}function h(u,f,d,g){let _=u!==null?u.length:0,m=null;if(_!==0){if(m=l.value,g!==!0||m===null){let p=d+_*4,E=f.matrixWorldInverse;a.getNormalMatrix(E),(m===null||m.length<p)&&(m=new Float32Array(p));for(let x=0,b=d;x!==_;++x,b+=4)o.copy(u[x]).applyMatrix4(E,a),o.normal.toArray(m,b),m[b+3]=o.constant}l.value=m,l.needsUpdate=!0}return e.numPlanes=_,e.numIntersection=0,m}}function US(n){let e=new WeakMap;function t(o,a){return a===_c?o.mapping=Rs:a===yc&&(o.mapping=Ps),o}function i(o){if(o&&o.isTexture){let a=o.mapping;if(a===_c||a===yc)if(e.has(o)){let l=e.get(o).texture;return t(l,o.mapping)}else{let l=o.image;if(l&&l.height>0){let c=new Ac(l.height/2);return c.fromEquirectangularTexture(n,o),e.set(o,c),o.addEventListener("dispose",s),t(c.texture,o.mapping)}else return null}}return o}function s(o){let a=o.target;a.removeEventListener("dispose",s);let l=e.get(a);l!==void 0&&(e.delete(a),l.dispose())}function r(){e=new WeakMap}return{get:i,dispose:r}}var Rc=class extends Qo{constructor(e=-1,t=1,i=1,s=-1,r=.1,o=2e3){super(),this.isOrthographicCamera=!0,this.type="OrthographicCamera",this.zoom=1,this.view=null,this.left=e,this.right=t,this.top=i,this.bottom=s,this.near=r,this.far=o,this.updateProjectionMatrix()}copy(e,t){return super.copy(e,t),this.left=e.left,this.right=e.right,this.top=e.top,this.bottom=e.bottom,this.near=e.near,this.far=e.far,this.zoom=e.zoom,this.view=e.view===null?null:Object.assign({},e.view),this}setViewOffset(e,t,i,s,r,o){this.view===null&&(this.view={enabled:!0,fullWidth:1,fullHeight:1,offsetX:0,offsetY:0,width:1,height:1}),this.view.enabled=!0,this.view.fullWidth=e,this.view.fullHeight=t,this.view.offsetX=i,this.view.offsetY=s,this.view.width=r,this.view.height=o,this.updateProjectionMatrix()}clearViewOffset(){this.view!==null&&(this.view.enabled=!1),this.updateProjectionMatrix()}updateProjectionMatrix(){let e=(this.right-this.left)/(2*this.zoom),t=(this.top-this.bottom)/(2*this.zoom),i=(this.right+this.left)/2,s=(this.top+this.bottom)/2,r=i-e,o=i+e,a=s+t,l=s-t;if(this.view!==null&&this.view.enabled){let c=(this.right-this.left)/this.view.fullWidth/this.zoom,h=(this.top-this.bottom)/this.view.fullHeight/this.zoom;r+=c*this.view.offsetX,o=r+c*this.view.width,a-=h*this.view.offsetY,l=a-h*this.view.height}this.projectionMatrix.makeOrthographic(r,o,a,l,this.near,this.far,this.coordinateSystem),this.projectionMatrixInverse.copy(this.projectionMatrix).invert()}toJSON(e){let t=super.toJSON(e);return t.object.zoom=this.zoom,t.object.left=this.left,t.object.right=this.right,t.object.top=this.top,t.object.bottom=this.bottom,t.object.near=this.near,t.object.far=this.far,this.view!==null&&(t.object.view=Object.assign({},this.view)),t}},ws=4,Yp=[.125,.215,.35,.446,.526,.582],Li=20,hc=new Rc,Zp=new We,uc=null,fc=0,dc=0,Ri=(1+Math.sqrt(5))/2,Ms=1/Ri,Jp=[new R(1,1,1),new R(-1,1,1),new R(1,1,-1),new R(-1,1,-1),new R(0,Ri,Ms),new R(0,Ri,-Ms),new R(Ms,0,Ri),new R(-Ms,0,Ri),new R(Ri,Ms,0),new R(-Ri,Ms,0)],na=class{constructor(e){this._renderer=e,this._pingPongRenderTarget=null,this._lodMax=0,this._cubeSize=0,this._lodPlanes=[],this._sizeLods=[],this._sigmas=[],this._blurMaterial=null,this._cubemapMaterial=null,this._equirectMaterial=null,this._compileMaterial(this._blurMaterial)}fromScene(e,t=0,i=.1,s=100){uc=this._renderer.getRenderTarget(),fc=this._renderer.getActiveCubeFace(),dc=this._renderer.getActiveMipmapLevel(),this._setSize(256);let r=this._allocateTargets();return r.depthBuffer=!0,this._sceneToCubeUV(e,i,s,r),t>0&&this._blur(r,0,0,t),this._applyPMREM(r),this._cleanup(r),r}fromEquirectangular(e,t=null){return this._fromTexture(e,t)}fromCubemap(e,t=null){return this._fromTexture(e,t)}compileCubemapShader(){this._cubemapMaterial===null&&(this._cubemapMaterial=jp(),this._compileMaterial(this._cubemapMaterial))}compileEquirectangularShader(){this._equirectMaterial===null&&(this._equirectMaterial=Kp(),this._compileMaterial(this._equirectMaterial))}dispose(){this._dispose(),this._cubemapMaterial!==null&&this._cubemapMaterial.dispose(),this._equirectMaterial!==null&&this._equirectMaterial.dispose()}_setSize(e){this._lodMax=Math.floor(Math.log2(e)),this._cubeSize=Math.pow(2,this._lodMax)}_dispose(){this._blurMaterial!==null&&this._blurMaterial.dispose(),this._pingPongRenderTarget!==null&&this._pingPongRenderTarget.dispose();for(let e=0;e<this._lodPlanes.length;e++)this._lodPlanes[e].dispose()}_cleanup(e){this._renderer.setRenderTarget(uc,fc,dc),e.scissorTest=!1,Do(e,0,0,e.width,e.height)}_fromTexture(e,t){e.mapping===Rs||e.mapping===Ps?this._setSize(e.image.length===0?16:e.image[0].width||e.image[0].image.width):this._setSize(e.image.width/4),uc=this._renderer.getRenderTarget(),fc=this._renderer.getActiveCubeFace(),dc=this._renderer.getActiveMipmapLevel();let i=t||this._allocateTargets();return this._textureToCubeUV(e,i),this._applyPMREM(i),this._cleanup(i),i}_allocateTargets(){let e=3*Math.max(this._cubeSize,112),t=4*this._cubeSize,i={magFilter:$t,minFilter:$t,generateMipmaps:!1,type:Mr,format:on,colorSpace:On,depthBuffer:!1},s=$p(e,t,i);if(this._pingPongRenderTarget===null||this._pingPongRenderTarget.width!==e||this._pingPongRenderTarget.height!==t){this._pingPongRenderTarget!==null&&this._dispose(),this._pingPongRenderTarget=$p(e,t,i);let{_lodMax:r}=this;({sizeLods:this._sizeLods,lodPlanes:this._lodPlanes,sigmas:this._sigmas}=NS(r)),this._blurMaterial=DS(r,e,t)}return s}_compileMaterial(e){let t=new mn(this._lodPlanes[0],e);this._renderer.compile(t,hc)}_sceneToCubeUV(e,t,i,s){let a=new Ht(90,1,t,i),l=[1,-1,1,1,1,1],c=[1,1,1,-1,-1,-1],h=this._renderer,u=h.autoClear,f=h.toneMapping;h.getClearColor(Zp),h.toneMapping=si,h.autoClear=!1;let d=new $o({name:"PMREM.Background",side:Bt,depthWrite:!1,depthTest:!1}),g=new mn(new Er,d),_=!1,m=e.background;m?m.isColor&&(d.color.copy(m),e.background=null,_=!0):(d.color.copy(Zp),_=!0);for(let p=0;p<6;p++){let E=p%3;E===0?(a.up.set(0,l[p],0),a.lookAt(c[p],0,0)):E===1?(a.up.set(0,0,l[p]),a.lookAt(0,c[p],0)):(a.up.set(0,l[p],0),a.lookAt(0,0,c[p]));let x=this._cubeSize;Do(s,E*x,p>2?x:0,x,x),h.setRenderTarget(s),_&&h.render(g,a),h.render(e,a)}g.geometry.dispose(),g.material.dispose(),h.toneMapping=f,h.autoClear=u,e.background=m}_textureToCubeUV(e,t){let i=this._renderer,s=e.mapping===Rs||e.mapping===Ps;s?(this._cubemapMaterial===null&&(this._cubemapMaterial=jp()),this._cubemapMaterial.uniforms.flipEnvMap.value=e.isRenderTargetTexture===!1?-1:1):this._equirectMaterial===null&&(this._equirectMaterial=Kp());let r=s?this._cubemapMaterial:this._equirectMaterial,o=new mn(this._lodPlanes[0],r),a=r.uniforms;a.envMap.value=e;let l=this._cubeSize;Do(t,0,0,3*l,2*l),i.setRenderTarget(t),i.render(o,hc)}_applyPMREM(e){let t=this._renderer,i=t.autoClear;t.autoClear=!1;for(let s=1;s<this._lodPlanes.length;s++){let r=Math.sqrt(this._sigmas[s]*this._sigmas[s]-this._sigmas[s-1]*this._sigmas[s-1]),o=Jp[(s-1)%Jp.length];this._blur(e,s-1,s,r,o)}t.autoClear=i}_blur(e,t,i,s,r){let o=this._pingPongRenderTarget;this._halfBlur(e,o,t,i,s,"latitudinal",r),this._halfBlur(o,e,i,i,s,"longitudinal",r)}_halfBlur(e,t,i,s,r,o,a){let l=this._renderer,c=this._blurMaterial;o!=="latitudinal"&&o!=="longitudinal"&&console.error("blur direction must be either latitudinal or longitudinal!");let h=3,u=new mn(this._lodPlanes[s],c),f=c.uniforms,d=this._sizeLods[i]-1,g=isFinite(r)?Math.PI/(2*d):2*Math.PI/(2*Li-1),_=r/g,m=isFinite(r)?1+Math.floor(h*_):Li;m>Li&&console.warn(`sigmaRadians, ${r}, is too large and will clip, as it requested ${m} samples when the maximum is set to ${Li}`);let p=[],E=0;for(let T=0;T<Li;++T){let W=T/_,M=Math.exp(-W*W/2);p.push(M),T===0?E+=M:T<m&&(E+=2*M)}for(let T=0;T<p.length;T++)p[T]=p[T]/E;f.envMap.value=e.texture,f.samples.value=m,f.weights.value=p,f.latitudinal.value=o==="latitudinal",a&&(f.poleAxis.value=a);let{_lodMax:x}=this;f.dTheta.value=g,f.mipInt.value=x-i;let b=this._sizeLods[s],P=3*b*(s>x-ws?s-x+ws:0),A=4*(this._cubeSize-b);Do(t,P,A,3*b,2*b),l.setRenderTarget(t),l.render(u,hc)}};function NS(n){let e=[],t=[],i=[],s=n,r=n-ws+1+Yp.length;for(let o=0;o<r;o++){let a=Math.pow(2,s);t.push(a);let l=1/a;o>n-ws?l=Yp[o-n+ws-1]:o===0&&(l=0),i.push(l);let c=1/(a-2),h=-c,u=1+c,f=[h,h,u,h,u,u,h,h,u,u,h,u],d=6,g=6,_=3,m=2,p=1,E=new Float32Array(_*g*d),x=new Float32Array(m*g*d),b=new Float32Array(p*g*d);for(let A=0;A<d;A++){let T=A%3*2/3-1,W=A>2?0:-1,M=[T,W,0,T+2/3,W,0,T+2/3,W+1,0,T,W,0,T+2/3,W+1,0,T,W+1,0];E.set(M,_*g*A),x.set(f,m*g*A);let w=[A,A,A,A,A,A];b.set(w,p*g*A)}let P=new Di;P.setAttribute("position",new jt(E,_)),P.setAttribute("uv",new jt(x,m)),P.setAttribute("faceIndex",new jt(b,p)),e.push(P),s>ws&&s--}return{lodPlanes:e,sizeLods:t,sigmas:i}}function $p(n,e,t){let i=new Bn(n,e,t);return i.texture.mapping=sa,i.texture.name="PMREM.cubeUv",i.scissorTest=!0,i}function Do(n,e,t,i,s){n.viewport.set(e,t,i,s),n.scissor.set(e,t,i,s)}function DS(n,e,t){let i=new Float32Array(Li),s=new R(0,1,0);return new Fn({name:"SphericalGaussianBlur",defines:{n:Li,CUBEUV_TEXEL_WIDTH:1/e,CUBEUV_TEXEL_HEIGHT:1/t,CUBEUV_MAX_MIP:`${n}.0`},uniforms:{envMap:{value:null},samples:{value:1},weights:{value:i},latitudinal:{value:!1},dTheta:{value:0},mipInt:{value:0},poleAxis:{value:s}},vertexShader:th(),fragmentShader:`

			precision mediump float;
			precision mediump int;

			varying vec3 vOutputDirection;

			uniform sampler2D envMap;
			uniform int samples;
			uniform float weights[ n ];
			uniform bool latitudinal;
			uniform float dTheta;
			uniform float mipInt;
			uniform vec3 poleAxis;

			#define ENVMAP_TYPE_CUBE_UV
			#include <cube_uv_reflection_fragment>

			vec3 getSample( float theta, vec3 axis ) {

				float cosTheta = cos( theta );
				// Rodrigues' axis-angle rotation
				vec3 sampleDirection = vOutputDirection * cosTheta
					+ cross( axis, vOutputDirection ) * sin( theta )
					+ axis * dot( axis, vOutputDirection ) * ( 1.0 - cosTheta );

				return bilinearCubeUV( envMap, sampleDirection, mipInt );

			}

			void main() {

				vec3 axis = latitudinal ? poleAxis : cross( poleAxis, vOutputDirection );

				if ( all( equal( axis, vec3( 0.0 ) ) ) ) {

					axis = vec3( vOutputDirection.z, 0.0, - vOutputDirection.x );

				}

				axis = normalize( axis );

				gl_FragColor = vec4( 0.0, 0.0, 0.0, 1.0 );
				gl_FragColor.rgb += weights[ 0 ] * getSample( 0.0, axis );

				for ( int i = 1; i < n; i++ ) {

					if ( i >= samples ) {

						break;

					}

					float theta = dTheta * float( i );
					gl_FragColor.rgb += weights[ i ] * getSample( -1.0 * theta, axis );
					gl_FragColor.rgb += weights[ i ] * getSample( theta, axis );

				}

			}
		`,blending:ii,depthTest:!1,depthWrite:!1})}function Kp(){return new Fn({name:"EquirectangularToCubeUV",uniforms:{envMap:{value:null}},vertexShader:th(),fragmentShader:`

			precision mediump float;
			precision mediump int;

			varying vec3 vOutputDirection;

			uniform sampler2D envMap;

			#include <common>

			void main() {

				vec3 outputDirection = normalize( vOutputDirection );
				vec2 uv = equirectUv( outputDirection );

				gl_FragColor = vec4( texture2D ( envMap, uv ).rgb, 1.0 );

			}
		`,blending:ii,depthTest:!1,depthWrite:!1})}function jp(){return new Fn({name:"CubemapToCubeUV",uniforms:{envMap:{value:null},flipEnvMap:{value:-1}},vertexShader:th(),fragmentShader:`

			precision mediump float;
			precision mediump int;

			uniform float flipEnvMap;

			varying vec3 vOutputDirection;

			uniform samplerCube envMap;

			void main() {

				gl_FragColor = textureCube( envMap, vec3( flipEnvMap * vOutputDirection.x, vOutputDirection.yz ) );

			}
		`,blending:ii,depthTest:!1,depthWrite:!1})}function th(){return`

		precision mediump float;
		precision mediump int;

		attribute float faceIndex;

		varying vec3 vOutputDirection;

		// RH coordinate system; PMREM face-indexing convention
		vec3 getDirection( vec2 uv, float face ) {

			uv = 2.0 * uv - 1.0;

			vec3 direction = vec3( uv, 1.0 );

			if ( face == 0.0 ) {

				direction = direction.zyx; // ( 1, v, u ) pos x

			} else if ( face == 1.0 ) {

				direction = direction.xzy;
				direction.xz *= -1.0; // ( -u, 1, -v ) pos y

			} else if ( face == 2.0 ) {

				direction.x *= -1.0; // ( -u, v, 1 ) pos z

			} else if ( face == 3.0 ) {

				direction = direction.zyx;
				direction.xz *= -1.0; // ( -1, v, -u ) neg x

			} else if ( face == 4.0 ) {

				direction = direction.xzy;
				direction.xy *= -1.0; // ( -u, -1, v ) neg y

			} else if ( face == 5.0 ) {

				direction.z *= -1.0; // ( u, v, -1 ) neg z

			}

			return direction;

		}

		void main() {

			vOutputDirection = getDirection( uv, faceIndex );
			gl_Position = vec4( position, 1.0 );

		}
	`}function OS(n){let e=new WeakMap,t=null;function i(a){if(a&&a.isTexture){let l=a.mapping,c=l===_c||l===yc,h=l===Rs||l===Ps;if(c||h)if(a.isRenderTargetTexture&&a.needsPMREMUpdate===!0){a.needsPMREMUpdate=!1;let u=e.get(a);return t===null&&(t=new na(n)),u=c?t.fromEquirectangular(a,u):t.fromCubemap(a,u),e.set(a,u),u.texture}else{if(e.has(a))return e.get(a).texture;{let u=a.image;if(c&&u&&u.height>0||h&&u&&s(u)){t===null&&(t=new na(n));let f=c?t.fromEquirectangular(a):t.fromCubemap(a);return e.set(a,f),a.addEventListener("dispose",r),f.texture}else return null}}}return a}function s(a){let l=0,c=6;for(let h=0;h<c;h++)a[h]!==void 0&&l++;return l===c}function r(a){let l=a.target;l.removeEventListener("dispose",r);let c=e.get(l);c!==void 0&&(e.delete(l),c.dispose())}function o(){e=new WeakMap,t!==null&&(t.dispose(),t=null)}return{get:i,dispose:o}}function BS(n){let e={};function t(i){if(e[i]!==void 0)return e[i];let s;switch(i){case"WEBGL_depth_texture":s=n.getExtension("WEBGL_depth_texture")||n.getExtension("MOZ_WEBGL_depth_texture")||n.getExtension("WEBKIT_WEBGL_depth_texture");break;case"EXT_texture_filter_anisotropic":s=n.getExtension("EXT_texture_filter_anisotropic")||n.getExtension("MOZ_EXT_texture_filter_anisotropic")||n.getExtension("WEBKIT_EXT_texture_filter_anisotropic");break;case"WEBGL_compressed_texture_s3tc":s=n.getExtension("WEBGL_compressed_texture_s3tc")||n.getExtension("MOZ_WEBGL_compressed_texture_s3tc")||n.getExtension("WEBKIT_WEBGL_compressed_texture_s3tc");break;case"WEBGL_compressed_texture_pvrtc":s=n.getExtension("WEBGL_compressed_texture_pvrtc")||n.getExtension("WEBKIT_WEBGL_compressed_texture_pvrtc");break;default:s=n.getExtension(i)}return e[i]=s,s}return{has:function(i){return t(i)!==null},init:function(i){i.isWebGL2?(t("EXT_color_buffer_float"),t("WEBGL_clip_cull_distance")):(t("WEBGL_depth_texture"),t("OES_texture_float"),t("OES_texture_half_float"),t("OES_texture_half_float_linear"),t("OES_standard_derivatives"),t("OES_element_index_uint"),t("OES_vertex_array_object"),t("ANGLE_instanced_arrays")),t("OES_texture_float_linear"),t("EXT_color_buffer_half_float"),t("WEBGL_multisampled_render_to_texture")},get:function(i){let s=t(i);return s===null&&console.warn("THREE.WebGLRenderer: "+i+" extension not supported."),s}}}function FS(n,e,t,i){let s={},r=new WeakMap;function o(u){let f=u.target;f.index!==null&&e.remove(f.index);for(let g in f.attributes)e.remove(f.attributes[g]);for(let g in f.morphAttributes){let _=f.morphAttributes[g];for(let m=0,p=_.length;m<p;m++)e.remove(_[m])}f.removeEventListener("dispose",o),delete s[f.id];let d=r.get(f);d&&(e.remove(d),r.delete(f)),i.releaseStatesOfGeometry(f),f.isInstancedBufferGeometry===!0&&delete f._maxInstanceCount,t.memory.geometries--}function a(u,f){return s[f.id]===!0||(f.addEventListener("dispose",o),s[f.id]=!0,t.memory.geometries++),f}function l(u){let f=u.attributes;for(let g in f)e.update(f[g],n.ARRAY_BUFFER);let d=u.morphAttributes;for(let g in d){let _=d[g];for(let m=0,p=_.length;m<p;m++)e.update(_[m],n.ARRAY_BUFFER)}}function c(u){let f=[],d=u.index,g=u.attributes.position,_=0;if(d!==null){let E=d.array;_=d.version;for(let x=0,b=E.length;x<b;x+=3){let P=E[x+0],A=E[x+1],T=E[x+2];f.push(P,A,A,T,T,P)}}else if(g!==void 0){let E=g.array;_=g.version;for(let x=0,b=E.length/3-1;x<b;x+=3){let P=x+0,A=x+1,T=x+2;f.push(P,A,A,T,T,P)}}else return;let m=new(Am(f)?jo:Ko)(f,1);m.version=_;let p=r.get(u);p&&e.remove(p),r.set(u,m)}function h(u){let f=r.get(u);if(f){let d=u.index;d!==null&&f.version<d.version&&c(u)}else c(u);return r.get(u)}return{get:a,update:l,getWireframeAttribute:h}}function kS(n,e,t,i){let s=i.isWebGL2,r;function o(d){r=d}let a,l;function c(d){a=d.type,l=d.bytesPerElement}function h(d,g){n.drawElements(r,g,a,d*l),t.update(g,r,1)}function u(d,g,_){if(_===0)return;let m,p;if(s)m=n,p="drawElementsInstanced";else if(m=e.get("ANGLE_instanced_arrays"),p="drawElementsInstancedANGLE",m===null){console.error("THREE.WebGLIndexedBufferRenderer: using THREE.InstancedBufferGeometry but hardware does not support extension ANGLE_instanced_arrays.");return}m[p](r,g,a,d*l,_),t.update(g,r,_)}function f(d,g,_){if(_===0)return;let m=e.get("WEBGL_multi_draw");if(m===null)for(let p=0;p<_;p++)this.render(d[p]/l,g[p]);else{m.multiDrawElementsWEBGL(r,g,0,a,d,0,_);let p=0;for(let E=0;E<_;E++)p+=g[E];t.update(p,r,1)}}this.setMode=o,this.setIndex=c,this.render=h,this.renderInstances=u,this.renderMultiDraw=f}function zS(n){let e={geometries:0,textures:0},t={frame:0,calls:0,triangles:0,points:0,lines:0};function i(r,o,a){switch(t.calls++,o){case n.TRIANGLES:t.triangles+=a*(r/3);break;case n.LINES:t.lines+=a*(r/2);break;case n.LINE_STRIP:t.lines+=a*(r-1);break;case n.LINE_LOOP:t.lines+=a*r;break;case n.POINTS:t.points+=a*r;break;default:console.error("THREE.WebGLInfo: Unknown draw mode:",o);break}}function s(){t.calls=0,t.triangles=0,t.points=0,t.lines=0}return{memory:e,render:t,programs:null,autoReset:!0,reset:s,update:i}}function VS(n,e){return n[0]-e[0]}function HS(n,e){return Math.abs(e[1])-Math.abs(n[1])}function GS(n,e,t){let i={},s=new Float32Array(8),r=new WeakMap,o=new xt,a=[];for(let c=0;c<8;c++)a[c]=[c,0];function l(c,h,u){let f=c.morphTargetInfluences;if(e.isWebGL2===!0){let d=h.morphAttributes.position||h.morphAttributes.normal||h.morphAttributes.color,g=d!==void 0?d.length:0,_=r.get(h);if(_===void 0||_.count!==g){let L=function(){Z.dispose(),r.delete(h),h.removeEventListener("dispose",L)};_!==void 0&&_.texture.dispose();let E=h.morphAttributes.position!==void 0,x=h.morphAttributes.normal!==void 0,b=h.morphAttributes.color!==void 0,P=h.morphAttributes.position||[],A=h.morphAttributes.normal||[],T=h.morphAttributes.color||[],W=0;E===!0&&(W=1),x===!0&&(W=2),b===!0&&(W=3);let M=h.attributes.position.count*W,w=1;M>e.maxTextureSize&&(w=Math.ceil(M/e.maxTextureSize),M=e.maxTextureSize);let k=new Float32Array(M*w*4*g),Z=new Zo(k,M,w,g);Z.type=ni,Z.needsUpdate=!0;let ne=W*4;for(let B=0;B<g;B++){let V=P[B],q=A[B],G=T[B],H=M*w*4*B;for(let $=0;$<V.count;$++){let Q=$*ne;E===!0&&(o.fromBufferAttribute(V,$),k[H+Q+0]=o.x,k[H+Q+1]=o.y,k[H+Q+2]=o.z,k[H+Q+3]=0),x===!0&&(o.fromBufferAttribute(q,$),k[H+Q+4]=o.x,k[H+Q+5]=o.y,k[H+Q+6]=o.z,k[H+Q+7]=0),b===!0&&(o.fromBufferAttribute(G,$),k[H+Q+8]=o.x,k[H+Q+9]=o.y,k[H+Q+10]=o.z,k[H+Q+11]=G.itemSize===4?o.w:1)}}_={count:g,texture:Z,size:new Ze(M,w)},r.set(h,_),h.addEventListener("dispose",L)}let m=0;for(let E=0;E<f.length;E++)m+=f[E];let p=h.morphTargetsRelative?1:1-m;u.getUniforms().setValue(n,"morphTargetBaseInfluence",p),u.getUniforms().setValue(n,"morphTargetInfluences",f),u.getUniforms().setValue(n,"morphTargetsTexture",_.texture,t),u.getUniforms().setValue(n,"morphTargetsTextureSize",_.size)}else{let d=f===void 0?0:f.length,g=i[h.id];if(g===void 0||g.length!==d){g=[];for(let x=0;x<d;x++)g[x]=[x,0];i[h.id]=g}for(let x=0;x<d;x++){let b=g[x];b[0]=x,b[1]=f[x]}g.sort(HS);for(let x=0;x<8;x++)x<d&&g[x][1]?(a[x][0]=g[x][0],a[x][1]=g[x][1]):(a[x][0]=Number.MAX_SAFE_INTEGER,a[x][1]=0);a.sort(VS);let _=h.morphAttributes.position,m=h.morphAttributes.normal,p=0;for(let x=0;x<8;x++){let b=a[x],P=b[0],A=b[1];P!==Number.MAX_SAFE_INTEGER&&A?(_&&h.getAttribute("morphTarget"+x)!==_[P]&&h.setAttribute("morphTarget"+x,_[P]),m&&h.getAttribute("morphNormal"+x)!==m[P]&&h.setAttribute("morphNormal"+x,m[P]),s[x]=A,p+=A):(_&&h.hasAttribute("morphTarget"+x)===!0&&h.deleteAttribute("morphTarget"+x),m&&h.hasAttribute("morphNormal"+x)===!0&&h.deleteAttribute("morphNormal"+x),s[x]=0)}let E=h.morphTargetsRelative?1:1-p;u.getUniforms().setValue(n,"morphTargetBaseInfluence",E),u.getUniforms().setValue(n,"morphTargetInfluences",s)}}return{update:l}}function WS(n,e,t,i){let s=new WeakMap;function r(l){let c=i.render.frame,h=l.geometry,u=e.get(l,h);if(s.get(u)!==c&&(e.update(u),s.set(u,c)),l.isInstancedMesh&&(l.hasEventListener("dispose",a)===!1&&l.addEventListener("dispose",a),s.get(l)!==c&&(t.update(l.instanceMatrix,n.ARRAY_BUFFER),l.instanceColor!==null&&t.update(l.instanceColor,n.ARRAY_BUFFER),s.set(l,c))),l.isSkinnedMesh){let f=l.skeleton;s.get(f)!==c&&(f.update(),s.set(f,c))}return u}function o(){s=new WeakMap}function a(l){let c=l.target;c.removeEventListener("dispose",a),t.remove(c.instanceMatrix),c.instanceColor!==null&&t.remove(c.instanceColor)}return{update:r,dispose:o}}var ia=class extends an{constructor(e,t,i,s,r,o,a,l,c,h){if(h=h!==void 0?h:Ui,h!==Ui&&h!==Ls)throw new Error("DepthTexture format must be either THREE.DepthFormat or THREE.DepthStencilFormat");i===void 0&&h===Ui&&(i=ti),i===void 0&&h===Ls&&(i=Ii),super(null,s,r,o,a,l,h,i,c),this.isDepthTexture=!0,this.image={width:e,height:t},this.magFilter=a!==void 0?a:Lt,this.minFilter=l!==void 0?l:Lt,this.flipY=!1,this.generateMipmaps=!1,this.compareFunction=null}copy(e){return super.copy(e),this.compareFunction=e.compareFunction,this}toJSON(e){let t=super.toJSON(e);return this.compareFunction!==null&&(t.compareFunction=this.compareFunction),t}},Lm=new an,Im=new ia(1,1);Im.compareFunction=Tm;var Um=new Zo,Nm=new bc,Dm=new ea,Qp=[],em=[],tm=new Float32Array(16),nm=new Float32Array(9),im=new Float32Array(4);function Os(n,e,t){let i=n[0];if(i<=0||i>0)return n;let s=e*t,r=Qp[s];if(r===void 0&&(r=new Float32Array(s),Qp[s]=r),e!==0){i.toArray(r,0);for(let o=1,a=0;o!==e;++o)a+=t,n[o].toArray(r,a)}return r}function ut(n,e){if(n.length!==e.length)return!1;for(let t=0,i=n.length;t<i;t++)if(n[t]!==e[t])return!1;return!0}function ft(n,e){for(let t=0,i=e.length;t<i;t++)n[t]=e[t]}function oa(n,e){let t=em[e];t===void 0&&(t=new Int32Array(e),em[e]=t);for(let i=0;i!==e;++i)t[i]=n.allocateTextureUnit();return t}function qS(n,e){let t=this.cache;t[0]!==e&&(n.uniform1f(this.addr,e),t[0]=e)}function XS(n,e){let t=this.cache;if(e.x!==void 0)(t[0]!==e.x||t[1]!==e.y)&&(n.uniform2f(this.addr,e.x,e.y),t[0]=e.x,t[1]=e.y);else{if(ut(t,e))return;n.uniform2fv(this.addr,e),ft(t,e)}}function YS(n,e){let t=this.cache;if(e.x!==void 0)(t[0]!==e.x||t[1]!==e.y||t[2]!==e.z)&&(n.uniform3f(this.addr,e.x,e.y,e.z),t[0]=e.x,t[1]=e.y,t[2]=e.z);else if(e.r!==void 0)(t[0]!==e.r||t[1]!==e.g||t[2]!==e.b)&&(n.uniform3f(this.addr,e.r,e.g,e.b),t[0]=e.r,t[1]=e.g,t[2]=e.b);else{if(ut(t,e))return;n.uniform3fv(this.addr,e),ft(t,e)}}function ZS(n,e){let t=this.cache;if(e.x!==void 0)(t[0]!==e.x||t[1]!==e.y||t[2]!==e.z||t[3]!==e.w)&&(n.uniform4f(this.addr,e.x,e.y,e.z,e.w),t[0]=e.x,t[1]=e.y,t[2]=e.z,t[3]=e.w);else{if(ut(t,e))return;n.uniform4fv(this.addr,e),ft(t,e)}}function JS(n,e){let t=this.cache,i=e.elements;if(i===void 0){if(ut(t,e))return;n.uniformMatrix2fv(this.addr,!1,e),ft(t,e)}else{if(ut(t,i))return;im.set(i),n.uniformMatrix2fv(this.addr,!1,im),ft(t,i)}}function $S(n,e){let t=this.cache,i=e.elements;if(i===void 0){if(ut(t,e))return;n.uniformMatrix3fv(this.addr,!1,e),ft(t,e)}else{if(ut(t,i))return;nm.set(i),n.uniformMatrix3fv(this.addr,!1,nm),ft(t,i)}}function KS(n,e){let t=this.cache,i=e.elements;if(i===void 0){if(ut(t,e))return;n.uniformMatrix4fv(this.addr,!1,e),ft(t,e)}else{if(ut(t,i))return;tm.set(i),n.uniformMatrix4fv(this.addr,!1,tm),ft(t,i)}}function jS(n,e){let t=this.cache;t[0]!==e&&(n.uniform1i(this.addr,e),t[0]=e)}function QS(n,e){let t=this.cache;if(e.x!==void 0)(t[0]!==e.x||t[1]!==e.y)&&(n.uniform2i(this.addr,e.x,e.y),t[0]=e.x,t[1]=e.y);else{if(ut(t,e))return;n.uniform2iv(this.addr,e),ft(t,e)}}function ew(n,e){let t=this.cache;if(e.x!==void 0)(t[0]!==e.x||t[1]!==e.y||t[2]!==e.z)&&(n.uniform3i(this.addr,e.x,e.y,e.z),t[0]=e.x,t[1]=e.y,t[2]=e.z);else{if(ut(t,e))return;n.uniform3iv(this.addr,e),ft(t,e)}}function tw(n,e){let t=this.cache;if(e.x!==void 0)(t[0]!==e.x||t[1]!==e.y||t[2]!==e.z||t[3]!==e.w)&&(n.uniform4i(this.addr,e.x,e.y,e.z,e.w),t[0]=e.x,t[1]=e.y,t[2]=e.z,t[3]=e.w);else{if(ut(t,e))return;n.uniform4iv(this.addr,e),ft(t,e)}}function nw(n,e){let t=this.cache;t[0]!==e&&(n.uniform1ui(this.addr,e),t[0]=e)}function iw(n,e){let t=this.cache;if(e.x!==void 0)(t[0]!==e.x||t[1]!==e.y)&&(n.uniform2ui(this.addr,e.x,e.y),t[0]=e.x,t[1]=e.y);else{if(ut(t,e))return;n.uniform2uiv(this.addr,e),ft(t,e)}}function sw(n,e){let t=this.cache;if(e.x!==void 0)(t[0]!==e.x||t[1]!==e.y||t[2]!==e.z)&&(n.uniform3ui(this.addr,e.x,e.y,e.z),t[0]=e.x,t[1]=e.y,t[2]=e.z);else{if(ut(t,e))return;n.uniform3uiv(this.addr,e),ft(t,e)}}function rw(n,e){let t=this.cache;if(e.x!==void 0)(t[0]!==e.x||t[1]!==e.y||t[2]!==e.z||t[3]!==e.w)&&(n.uniform4ui(this.addr,e.x,e.y,e.z,e.w),t[0]=e.x,t[1]=e.y,t[2]=e.z,t[3]=e.w);else{if(ut(t,e))return;n.uniform4uiv(this.addr,e),ft(t,e)}}function ow(n,e,t){let i=this.cache,s=t.allocateTextureUnit();i[0]!==s&&(n.uniform1i(this.addr,s),i[0]=s);let r=this.type===n.SAMPLER_2D_SHADOW?Im:Lm;t.setTexture2D(e||r,s)}function aw(n,e,t){let i=this.cache,s=t.allocateTextureUnit();i[0]!==s&&(n.uniform1i(this.addr,s),i[0]=s),t.setTexture3D(e||Nm,s)}function lw(n,e,t){let i=this.cache,s=t.allocateTextureUnit();i[0]!==s&&(n.uniform1i(this.addr,s),i[0]=s),t.setTextureCube(e||Dm,s)}function cw(n,e,t){let i=this.cache,s=t.allocateTextureUnit();i[0]!==s&&(n.uniform1i(this.addr,s),i[0]=s),t.setTexture2DArray(e||Um,s)}function hw(n){switch(n){case 5126:return qS;case 35664:return XS;case 35665:return YS;case 35666:return ZS;case 35674:return JS;case 35675:return $S;case 35676:return KS;case 5124:case 35670:return jS;case 35667:case 35671:return QS;case 35668:case 35672:return ew;case 35669:case 35673:return tw;case 5125:return nw;case 36294:return iw;case 36295:return sw;case 36296:return rw;case 35678:case 36198:case 36298:case 36306:case 35682:return ow;case 35679:case 36299:case 36307:return aw;case 35680:case 36300:case 36308:case 36293:return lw;case 36289:case 36303:case 36311:case 36292:return cw}}function uw(n,e){n.uniform1fv(this.addr,e)}function fw(n,e){let t=Os(e,this.size,2);n.uniform2fv(this.addr,t)}function dw(n,e){let t=Os(e,this.size,3);n.uniform3fv(this.addr,t)}function pw(n,e){let t=Os(e,this.size,4);n.uniform4fv(this.addr,t)}function mw(n,e){let t=Os(e,this.size,4);n.uniformMatrix2fv(this.addr,!1,t)}function gw(n,e){let t=Os(e,this.size,9);n.uniformMatrix3fv(this.addr,!1,t)}function _w(n,e){let t=Os(e,this.size,16);n.uniformMatrix4fv(this.addr,!1,t)}function yw(n,e){n.uniform1iv(this.addr,e)}function xw(n,e){n.uniform2iv(this.addr,e)}function vw(n,e){n.uniform3iv(this.addr,e)}function Mw(n,e){n.uniform4iv(this.addr,e)}function Sw(n,e){n.uniform1uiv(this.addr,e)}function ww(n,e){n.uniform2uiv(this.addr,e)}function Ew(n,e){n.uniform3uiv(this.addr,e)}function bw(n,e){n.uniform4uiv(this.addr,e)}function Tw(n,e,t){let i=this.cache,s=e.length,r=oa(t,s);ut(i,r)||(n.uniform1iv(this.addr,r),ft(i,r));for(let o=0;o!==s;++o)t.setTexture2D(e[o]||Lm,r[o])}function Aw(n,e,t){let i=this.cache,s=e.length,r=oa(t,s);ut(i,r)||(n.uniform1iv(this.addr,r),ft(i,r));for(let o=0;o!==s;++o)t.setTexture3D(e[o]||Nm,r[o])}function Cw(n,e,t){let i=this.cache,s=e.length,r=oa(t,s);ut(i,r)||(n.uniform1iv(this.addr,r),ft(i,r));for(let o=0;o!==s;++o)t.setTextureCube(e[o]||Dm,r[o])}function Rw(n,e,t){let i=this.cache,s=e.length,r=oa(t,s);ut(i,r)||(n.uniform1iv(this.addr,r),ft(i,r));for(let o=0;o!==s;++o)t.setTexture2DArray(e[o]||Um,r[o])}function Pw(n){switch(n){case 5126:return uw;case 35664:return fw;case 35665:return dw;case 35666:return pw;case 35674:return mw;case 35675:return gw;case 35676:return _w;case 5124:case 35670:return yw;case 35667:case 35671:return xw;case 35668:case 35672:return vw;case 35669:case 35673:return Mw;case 5125:return Sw;case 36294:return ww;case 36295:return Ew;case 36296:return bw;case 35678:case 36198:case 36298:case 36306:case 35682:return Tw;case 35679:case 36299:case 36307:return Aw;case 35680:case 36300:case 36308:case 36293:return Cw;case 36289:case 36303:case 36311:case 36292:return Rw}}var Pc=class{constructor(e,t,i){this.id=e,this.addr=i,this.cache=[],this.type=t.type,this.setValue=hw(t.type)}},Lc=class{constructor(e,t,i){this.id=e,this.addr=i,this.cache=[],this.type=t.type,this.size=t.size,this.setValue=Pw(t.type)}},Ic=class{constructor(e){this.id=e,this.seq=[],this.map={}}setValue(e,t,i){let s=this.seq;for(let r=0,o=s.length;r!==o;++r){let a=s[r];a.setValue(e,t[a.id],i)}}},pc=/(\w+)(\])?(\[|\.)?/g;function sm(n,e){n.seq.push(e),n.map[e.id]=e}function Lw(n,e,t){let i=n.name,s=i.length;for(pc.lastIndex=0;;){let r=pc.exec(i),o=pc.lastIndex,a=r[1],l=r[2]==="]",c=r[3];if(l&&(a=a|0),c===void 0||c==="["&&o+2===s){sm(t,c===void 0?new Pc(a,n,e):new Lc(a,n,e));break}else{let u=t.map[a];u===void 0&&(u=new Ic(a),sm(t,u)),t=u}}}var Cs=class{constructor(e,t){this.seq=[],this.map={};let i=e.getProgramParameter(t,e.ACTIVE_UNIFORMS);for(let s=0;s<i;++s){let r=e.getActiveUniform(t,s),o=e.getUniformLocation(t,r.name);Lw(r,o,this)}}setValue(e,t,i,s){let r=this.map[t];r!==void 0&&r.setValue(e,i,s)}setOptional(e,t,i){let s=t[i];s!==void 0&&this.setValue(e,i,s)}static upload(e,t,i,s){for(let r=0,o=t.length;r!==o;++r){let a=t[r],l=i[a.id];l.needsUpdate!==!1&&a.setValue(e,l.value,s)}}static seqWithValue(e,t){let i=[];for(let s=0,r=e.length;s!==r;++s){let o=e[s];o.id in t&&i.push(o)}return i}};function rm(n,e,t){let i=n.createShader(e);return n.shaderSource(i,t),n.compileShader(i),i}var Iw=37297,Uw=0;function Nw(n,e){let t=n.split(`
`),i=[],s=Math.max(e-6,0),r=Math.min(e+6,t.length);for(let o=s;o<r;o++){let a=o+1;i.push(`${a===e?">":" "} ${a}: ${t[o]}`)}return i.join(`
`)}function Dw(n){let e=Ye.getPrimaries(Ye.workingColorSpace),t=Ye.getPrimaries(n),i;switch(e===t?i="":e===Go&&t===Ho?i="LinearDisplayP3ToLinearSRGB":e===Ho&&t===Go&&(i="LinearSRGBToLinearDisplayP3"),n){case On:case ra:return[i,"LinearTransferOETF"];case yt:case eh:return[i,"sRGBTransferOETF"];default:return console.warn("THREE.WebGLProgram: Unsupported color space:",n),[i,"LinearTransferOETF"]}}function om(n,e,t){let i=n.getShaderParameter(e,n.COMPILE_STATUS),s=n.getShaderInfoLog(e).trim();if(i&&s==="")return"";let r=/ERROR: 0:(\d+)/.exec(s);if(r){let o=parseInt(r[1]);return t.toUpperCase()+`

`+s+`

`+Nw(n.getShaderSource(e),o)}else return s}function Ow(n,e){let t=Dw(e);return`vec4 ${n}( vec4 value ) { return ${t[0]}( ${t[1]}( value ) ); }`}function Bw(n,e){let t;switch(e){case ev:t="Linear";break;case tv:t="Reinhard";break;case nv:t="OptimizedCineon";break;case iv:t="ACESFilmic";break;case rv:t="AgX";break;case sv:t="Custom";break;default:console.warn("THREE.WebGLProgram: Unsupported toneMapping:",e),t="Linear"}return"vec3 "+n+"( vec3 color ) { return "+t+"ToneMapping( color ); }"}function Fw(n){return[n.extensionDerivatives||n.envMapCubeUVHeight||n.bumpMap||n.normalMapTangentSpace||n.clearcoatNormalMap||n.flatShading||n.shaderID==="physical"?"#extension GL_OES_standard_derivatives : enable":"",(n.extensionFragDepth||n.logarithmicDepthBuffer)&&n.rendererExtensionFragDepth?"#extension GL_EXT_frag_depth : enable":"",n.extensionDrawBuffers&&n.rendererExtensionDrawBuffers?"#extension GL_EXT_draw_buffers : require":"",(n.extensionShaderTextureLOD||n.envMap||n.transmission)&&n.rendererExtensionShaderTextureLod?"#extension GL_EXT_shader_texture_lod : enable":""].filter(Es).join(`
`)}function kw(n){return[n.extensionClipCullDistance?"#extension GL_ANGLE_clip_cull_distance : require":""].filter(Es).join(`
`)}function zw(n){let e=[];for(let t in n){let i=n[t];i!==!1&&e.push("#define "+t+" "+i)}return e.join(`
`)}function Vw(n,e){let t={},i=n.getProgramParameter(e,n.ACTIVE_ATTRIBUTES);for(let s=0;s<i;s++){let r=n.getActiveAttrib(e,s),o=r.name,a=1;r.type===n.FLOAT_MAT2&&(a=2),r.type===n.FLOAT_MAT3&&(a=3),r.type===n.FLOAT_MAT4&&(a=4),t[o]={type:r.type,location:n.getAttribLocation(e,o),locationSize:a}}return t}function Es(n){return n!==""}function am(n,e){let t=e.numSpotLightShadows+e.numSpotLightMaps-e.numSpotLightShadowsWithMaps;return n.replace(/NUM_DIR_LIGHTS/g,e.numDirLights).replace(/NUM_SPOT_LIGHTS/g,e.numSpotLights).replace(/NUM_SPOT_LIGHT_MAPS/g,e.numSpotLightMaps).replace(/NUM_SPOT_LIGHT_COORDS/g,t).replace(/NUM_RECT_AREA_LIGHTS/g,e.numRectAreaLights).replace(/NUM_POINT_LIGHTS/g,e.numPointLights).replace(/NUM_HEMI_LIGHTS/g,e.numHemiLights).replace(/NUM_DIR_LIGHT_SHADOWS/g,e.numDirLightShadows).replace(/NUM_SPOT_LIGHT_SHADOWS_WITH_MAPS/g,e.numSpotLightShadowsWithMaps).replace(/NUM_SPOT_LIGHT_SHADOWS/g,e.numSpotLightShadows).replace(/NUM_POINT_LIGHT_SHADOWS/g,e.numPointLightShadows)}function lm(n,e){return n.replace(/NUM_CLIPPING_PLANES/g,e.numClippingPlanes).replace(/UNION_CLIPPING_PLANES/g,e.numClippingPlanes-e.numClipIntersection)}var Hw=/^[ \t]*#include +<([\w\d./]+)>/gm;function Uc(n){return n.replace(Hw,Ww)}var Gw=new Map([["encodings_fragment","colorspace_fragment"],["encodings_pars_fragment","colorspace_pars_fragment"],["output_fragment","opaque_fragment"]]);function Ww(n,e){let t=Ie[e];if(t===void 0){let i=Gw.get(e);if(i!==void 0)t=Ie[i],console.warn('THREE.WebGLRenderer: Shader chunk "%s" has been deprecated. Use "%s" instead.',e,i);else throw new Error("Can not resolve #include <"+e+">")}return Uc(t)}var qw=/#pragma unroll_loop_start\s+for\s*\(\s*int\s+i\s*=\s*(\d+)\s*;\s*i\s*<\s*(\d+)\s*;\s*i\s*\+\+\s*\)\s*{([\s\S]+?)}\s+#pragma unroll_loop_end/g;function cm(n){return n.replace(qw,Xw)}function Xw(n,e,t,i){let s="";for(let r=parseInt(e);r<parseInt(t);r++)s+=i.replace(/\[\s*i\s*\]/g,"[ "+r+" ]").replace(/UNROLLED_LOOP_INDEX/g,r);return s}function hm(n){let e="precision "+n.precision+` float;
precision `+n.precision+" int;";return n.precision==="highp"?e+=`
#define HIGH_PRECISION`:n.precision==="mediump"?e+=`
#define MEDIUM_PRECISION`:n.precision==="lowp"&&(e+=`
#define LOW_PRECISION`),e}function Yw(n){let e="SHADOWMAP_TYPE_BASIC";return n.shadowMapType===mm?e="SHADOWMAP_TYPE_PCF":n.shadowMapType===Cx?e="SHADOWMAP_TYPE_PCF_SOFT":n.shadowMapType===Ln&&(e="SHADOWMAP_TYPE_VSM"),e}function Zw(n){let e="ENVMAP_TYPE_CUBE";if(n.envMap)switch(n.envMapMode){case Rs:case Ps:e="ENVMAP_TYPE_CUBE";break;case sa:e="ENVMAP_TYPE_CUBE_UV";break}return e}function Jw(n){let e="ENVMAP_MODE_REFLECTION";if(n.envMap)switch(n.envMapMode){case Ps:e="ENVMAP_MODE_REFRACTION";break}return e}function $w(n){let e="ENVMAP_BLENDING_NONE";if(n.envMap)switch(n.combine){case gm:e="ENVMAP_BLENDING_MULTIPLY";break;case jx:e="ENVMAP_BLENDING_MIX";break;case Qx:e="ENVMAP_BLENDING_ADD";break}return e}function Kw(n){let e=n.envMapCubeUVHeight;if(e===null)return null;let t=Math.log2(e)-2,i=1/e;return{texelWidth:1/(3*Math.max(Math.pow(2,t),7*16)),texelHeight:i,maxMip:t}}function jw(n,e,t,i){let s=n.getContext(),r=t.defines,o=t.vertexShader,a=t.fragmentShader,l=Yw(t),c=Zw(t),h=Jw(t),u=$w(t),f=Kw(t),d=t.isWebGL2?"":Fw(t),g=kw(t),_=zw(r),m=s.createProgram(),p,E,x=t.glslVersion?"#version "+t.glslVersion+`
`:"";t.isRawShaderMaterial?(p=["#define SHADER_TYPE "+t.shaderType,"#define SHADER_NAME "+t.shaderName,_].filter(Es).join(`
`),p.length>0&&(p+=`
`),E=[d,"#define SHADER_TYPE "+t.shaderType,"#define SHADER_NAME "+t.shaderName,_].filter(Es).join(`
`),E.length>0&&(E+=`
`)):(p=[hm(t),"#define SHADER_TYPE "+t.shaderType,"#define SHADER_NAME "+t.shaderName,_,t.extensionClipCullDistance?"#define USE_CLIP_DISTANCE":"",t.batching?"#define USE_BATCHING":"",t.instancing?"#define USE_INSTANCING":"",t.instancingColor?"#define USE_INSTANCING_COLOR":"",t.useFog&&t.fog?"#define USE_FOG":"",t.useFog&&t.fogExp2?"#define FOG_EXP2":"",t.map?"#define USE_MAP":"",t.envMap?"#define USE_ENVMAP":"",t.envMap?"#define "+h:"",t.lightMap?"#define USE_LIGHTMAP":"",t.aoMap?"#define USE_AOMAP":"",t.bumpMap?"#define USE_BUMPMAP":"",t.normalMap?"#define USE_NORMALMAP":"",t.normalMapObjectSpace?"#define USE_NORMALMAP_OBJECTSPACE":"",t.normalMapTangentSpace?"#define USE_NORMALMAP_TANGENTSPACE":"",t.displacementMap?"#define USE_DISPLACEMENTMAP":"",t.emissiveMap?"#define USE_EMISSIVEMAP":"",t.anisotropy?"#define USE_ANISOTROPY":"",t.anisotropyMap?"#define USE_ANISOTROPYMAP":"",t.clearcoatMap?"#define USE_CLEARCOATMAP":"",t.clearcoatRoughnessMap?"#define USE_CLEARCOAT_ROUGHNESSMAP":"",t.clearcoatNormalMap?"#define USE_CLEARCOAT_NORMALMAP":"",t.iridescenceMap?"#define USE_IRIDESCENCEMAP":"",t.iridescenceThicknessMap?"#define USE_IRIDESCENCE_THICKNESSMAP":"",t.specularMap?"#define USE_SPECULARMAP":"",t.specularColorMap?"#define USE_SPECULAR_COLORMAP":"",t.specularIntensityMap?"#define USE_SPECULAR_INTENSITYMAP":"",t.roughnessMap?"#define USE_ROUGHNESSMAP":"",t.metalnessMap?"#define USE_METALNESSMAP":"",t.alphaMap?"#define USE_ALPHAMAP":"",t.alphaHash?"#define USE_ALPHAHASH":"",t.transmission?"#define USE_TRANSMISSION":"",t.transmissionMap?"#define USE_TRANSMISSIONMAP":"",t.thicknessMap?"#define USE_THICKNESSMAP":"",t.sheenColorMap?"#define USE_SHEEN_COLORMAP":"",t.sheenRoughnessMap?"#define USE_SHEEN_ROUGHNESSMAP":"",t.mapUv?"#define MAP_UV "+t.mapUv:"",t.alphaMapUv?"#define ALPHAMAP_UV "+t.alphaMapUv:"",t.lightMapUv?"#define LIGHTMAP_UV "+t.lightMapUv:"",t.aoMapUv?"#define AOMAP_UV "+t.aoMapUv:"",t.emissiveMapUv?"#define EMISSIVEMAP_UV "+t.emissiveMapUv:"",t.bumpMapUv?"#define BUMPMAP_UV "+t.bumpMapUv:"",t.normalMapUv?"#define NORMALMAP_UV "+t.normalMapUv:"",t.displacementMapUv?"#define DISPLACEMENTMAP_UV "+t.displacementMapUv:"",t.metalnessMapUv?"#define METALNESSMAP_UV "+t.metalnessMapUv:"",t.roughnessMapUv?"#define ROUGHNESSMAP_UV "+t.roughnessMapUv:"",t.anisotropyMapUv?"#define ANISOTROPYMAP_UV "+t.anisotropyMapUv:"",t.clearcoatMapUv?"#define CLEARCOATMAP_UV "+t.clearcoatMapUv:"",t.clearcoatNormalMapUv?"#define CLEARCOAT_NORMALMAP_UV "+t.clearcoatNormalMapUv:"",t.clearcoatRoughnessMapUv?"#define CLEARCOAT_ROUGHNESSMAP_UV "+t.clearcoatRoughnessMapUv:"",t.iridescenceMapUv?"#define IRIDESCENCEMAP_UV "+t.iridescenceMapUv:"",t.iridescenceThicknessMapUv?"#define IRIDESCENCE_THICKNESSMAP_UV "+t.iridescenceThicknessMapUv:"",t.sheenColorMapUv?"#define SHEEN_COLORMAP_UV "+t.sheenColorMapUv:"",t.sheenRoughnessMapUv?"#define SHEEN_ROUGHNESSMAP_UV "+t.sheenRoughnessMapUv:"",t.specularMapUv?"#define SPECULARMAP_UV "+t.specularMapUv:"",t.specularColorMapUv?"#define SPECULAR_COLORMAP_UV "+t.specularColorMapUv:"",t.specularIntensityMapUv?"#define SPECULAR_INTENSITYMAP_UV "+t.specularIntensityMapUv:"",t.transmissionMapUv?"#define TRANSMISSIONMAP_UV "+t.transmissionMapUv:"",t.thicknessMapUv?"#define THICKNESSMAP_UV "+t.thicknessMapUv:"",t.vertexTangents&&t.flatShading===!1?"#define USE_TANGENT":"",t.vertexColors?"#define USE_COLOR":"",t.vertexAlphas?"#define USE_COLOR_ALPHA":"",t.vertexUv1s?"#define USE_UV1":"",t.vertexUv2s?"#define USE_UV2":"",t.vertexUv3s?"#define USE_UV3":"",t.pointsUvs?"#define USE_POINTS_UV":"",t.flatShading?"#define FLAT_SHADED":"",t.skinning?"#define USE_SKINNING":"",t.morphTargets?"#define USE_MORPHTARGETS":"",t.morphNormals&&t.flatShading===!1?"#define USE_MORPHNORMALS":"",t.morphColors&&t.isWebGL2?"#define USE_MORPHCOLORS":"",t.morphTargetsCount>0&&t.isWebGL2?"#define MORPHTARGETS_TEXTURE":"",t.morphTargetsCount>0&&t.isWebGL2?"#define MORPHTARGETS_TEXTURE_STRIDE "+t.morphTextureStride:"",t.morphTargetsCount>0&&t.isWebGL2?"#define MORPHTARGETS_COUNT "+t.morphTargetsCount:"",t.doubleSided?"#define DOUBLE_SIDED":"",t.flipSided?"#define FLIP_SIDED":"",t.shadowMapEnabled?"#define USE_SHADOWMAP":"",t.shadowMapEnabled?"#define "+l:"",t.sizeAttenuation?"#define USE_SIZEATTENUATION":"",t.numLightProbes>0?"#define USE_LIGHT_PROBES":"",t.useLegacyLights?"#define LEGACY_LIGHTS":"",t.logarithmicDepthBuffer?"#define USE_LOGDEPTHBUF":"",t.logarithmicDepthBuffer&&t.rendererExtensionFragDepth?"#define USE_LOGDEPTHBUF_EXT":"","uniform mat4 modelMatrix;","uniform mat4 modelViewMatrix;","uniform mat4 projectionMatrix;","uniform mat4 viewMatrix;","uniform mat3 normalMatrix;","uniform vec3 cameraPosition;","uniform bool isOrthographic;","#ifdef USE_INSTANCING","	attribute mat4 instanceMatrix;","#endif","#ifdef USE_INSTANCING_COLOR","	attribute vec3 instanceColor;","#endif","attribute vec3 position;","attribute vec3 normal;","attribute vec2 uv;","#ifdef USE_UV1","	attribute vec2 uv1;","#endif","#ifdef USE_UV2","	attribute vec2 uv2;","#endif","#ifdef USE_UV3","	attribute vec2 uv3;","#endif","#ifdef USE_TANGENT","	attribute vec4 tangent;","#endif","#if defined( USE_COLOR_ALPHA )","	attribute vec4 color;","#elif defined( USE_COLOR )","	attribute vec3 color;","#endif","#if ( defined( USE_MORPHTARGETS ) && ! defined( MORPHTARGETS_TEXTURE ) )","	attribute vec3 morphTarget0;","	attribute vec3 morphTarget1;","	attribute vec3 morphTarget2;","	attribute vec3 morphTarget3;","	#ifdef USE_MORPHNORMALS","		attribute vec3 morphNormal0;","		attribute vec3 morphNormal1;","		attribute vec3 morphNormal2;","		attribute vec3 morphNormal3;","	#else","		attribute vec3 morphTarget4;","		attribute vec3 morphTarget5;","		attribute vec3 morphTarget6;","		attribute vec3 morphTarget7;","	#endif","#endif","#ifdef USE_SKINNING","	attribute vec4 skinIndex;","	attribute vec4 skinWeight;","#endif",`
`].filter(Es).join(`
`),E=[d,hm(t),"#define SHADER_TYPE "+t.shaderType,"#define SHADER_NAME "+t.shaderName,_,t.useFog&&t.fog?"#define USE_FOG":"",t.useFog&&t.fogExp2?"#define FOG_EXP2":"",t.map?"#define USE_MAP":"",t.matcap?"#define USE_MATCAP":"",t.envMap?"#define USE_ENVMAP":"",t.envMap?"#define "+c:"",t.envMap?"#define "+h:"",t.envMap?"#define "+u:"",f?"#define CUBEUV_TEXEL_WIDTH "+f.texelWidth:"",f?"#define CUBEUV_TEXEL_HEIGHT "+f.texelHeight:"",f?"#define CUBEUV_MAX_MIP "+f.maxMip+".0":"",t.lightMap?"#define USE_LIGHTMAP":"",t.aoMap?"#define USE_AOMAP":"",t.bumpMap?"#define USE_BUMPMAP":"",t.normalMap?"#define USE_NORMALMAP":"",t.normalMapObjectSpace?"#define USE_NORMALMAP_OBJECTSPACE":"",t.normalMapTangentSpace?"#define USE_NORMALMAP_TANGENTSPACE":"",t.emissiveMap?"#define USE_EMISSIVEMAP":"",t.anisotropy?"#define USE_ANISOTROPY":"",t.anisotropyMap?"#define USE_ANISOTROPYMAP":"",t.clearcoat?"#define USE_CLEARCOAT":"",t.clearcoatMap?"#define USE_CLEARCOATMAP":"",t.clearcoatRoughnessMap?"#define USE_CLEARCOAT_ROUGHNESSMAP":"",t.clearcoatNormalMap?"#define USE_CLEARCOAT_NORMALMAP":"",t.iridescence?"#define USE_IRIDESCENCE":"",t.iridescenceMap?"#define USE_IRIDESCENCEMAP":"",t.iridescenceThicknessMap?"#define USE_IRIDESCENCE_THICKNESSMAP":"",t.specularMap?"#define USE_SPECULARMAP":"",t.specularColorMap?"#define USE_SPECULAR_COLORMAP":"",t.specularIntensityMap?"#define USE_SPECULAR_INTENSITYMAP":"",t.roughnessMap?"#define USE_ROUGHNESSMAP":"",t.metalnessMap?"#define USE_METALNESSMAP":"",t.alphaMap?"#define USE_ALPHAMAP":"",t.alphaTest?"#define USE_ALPHATEST":"",t.alphaHash?"#define USE_ALPHAHASH":"",t.sheen?"#define USE_SHEEN":"",t.sheenColorMap?"#define USE_SHEEN_COLORMAP":"",t.sheenRoughnessMap?"#define USE_SHEEN_ROUGHNESSMAP":"",t.transmission?"#define USE_TRANSMISSION":"",t.transmissionMap?"#define USE_TRANSMISSIONMAP":"",t.thicknessMap?"#define USE_THICKNESSMAP":"",t.vertexTangents&&t.flatShading===!1?"#define USE_TANGENT":"",t.vertexColors||t.instancingColor?"#define USE_COLOR":"",t.vertexAlphas?"#define USE_COLOR_ALPHA":"",t.vertexUv1s?"#define USE_UV1":"",t.vertexUv2s?"#define USE_UV2":"",t.vertexUv3s?"#define USE_UV3":"",t.pointsUvs?"#define USE_POINTS_UV":"",t.gradientMap?"#define USE_GRADIENTMAP":"",t.flatShading?"#define FLAT_SHADED":"",t.doubleSided?"#define DOUBLE_SIDED":"",t.flipSided?"#define FLIP_SIDED":"",t.shadowMapEnabled?"#define USE_SHADOWMAP":"",t.shadowMapEnabled?"#define "+l:"",t.premultipliedAlpha?"#define PREMULTIPLIED_ALPHA":"",t.numLightProbes>0?"#define USE_LIGHT_PROBES":"",t.useLegacyLights?"#define LEGACY_LIGHTS":"",t.decodeVideoTexture?"#define DECODE_VIDEO_TEXTURE":"",t.logarithmicDepthBuffer?"#define USE_LOGDEPTHBUF":"",t.logarithmicDepthBuffer&&t.rendererExtensionFragDepth?"#define USE_LOGDEPTHBUF_EXT":"","uniform mat4 viewMatrix;","uniform vec3 cameraPosition;","uniform bool isOrthographic;",t.toneMapping!==si?"#define TONE_MAPPING":"",t.toneMapping!==si?Ie.tonemapping_pars_fragment:"",t.toneMapping!==si?Bw("toneMapping",t.toneMapping):"",t.dithering?"#define DITHERING":"",t.opaque?"#define OPAQUE":"",Ie.colorspace_pars_fragment,Ow("linearToOutputTexel",t.outputColorSpace),t.useDepthPacking?"#define DEPTH_PACKING "+t.depthPacking:"",`
`].filter(Es).join(`
`)),o=Uc(o),o=am(o,t),o=lm(o,t),a=Uc(a),a=am(a,t),a=lm(a,t),o=cm(o),a=cm(a),t.isWebGL2&&t.isRawShaderMaterial!==!0&&(x=`#version 300 es
`,p=[g,"precision mediump sampler2DArray;","#define attribute in","#define varying out","#define texture2D texture"].join(`
`)+`
`+p,E=["precision mediump sampler2DArray;","#define varying in",t.glslVersion===Rp?"":"layout(location = 0) out highp vec4 pc_fragColor;",t.glslVersion===Rp?"":"#define gl_FragColor pc_fragColor","#define gl_FragDepthEXT gl_FragDepth","#define texture2D texture","#define textureCube texture","#define texture2DProj textureProj","#define texture2DLodEXT textureLod","#define texture2DProjLodEXT textureProjLod","#define textureCubeLodEXT textureLod","#define texture2DGradEXT textureGrad","#define texture2DProjGradEXT textureProjGrad","#define textureCubeGradEXT textureGrad"].join(`
`)+`
`+E);let b=x+p+o,P=x+E+a,A=rm(s,s.VERTEX_SHADER,b),T=rm(s,s.FRAGMENT_SHADER,P);s.attachShader(m,A),s.attachShader(m,T),t.index0AttributeName!==void 0?s.bindAttribLocation(m,0,t.index0AttributeName):t.morphTargets===!0&&s.bindAttribLocation(m,0,"position"),s.linkProgram(m);function W(Z){if(n.debug.checkShaderErrors){let ne=s.getProgramInfoLog(m).trim(),L=s.getShaderInfoLog(A).trim(),B=s.getShaderInfoLog(T).trim(),V=!0,q=!0;if(s.getProgramParameter(m,s.LINK_STATUS)===!1)if(V=!1,typeof n.debug.onShaderError=="function")n.debug.onShaderError(s,m,A,T);else{let G=om(s,A,"vertex"),H=om(s,T,"fragment");console.error("THREE.WebGLProgram: Shader Error "+s.getError()+" - VALIDATE_STATUS "+s.getProgramParameter(m,s.VALIDATE_STATUS)+`

Program Info Log: `+ne+`
`+G+`
`+H)}else ne!==""?console.warn("THREE.WebGLProgram: Program Info Log:",ne):(L===""||B==="")&&(q=!1);q&&(Z.diagnostics={runnable:V,programLog:ne,vertexShader:{log:L,prefix:p},fragmentShader:{log:B,prefix:E}})}s.deleteShader(A),s.deleteShader(T),M=new Cs(s,m),w=Vw(s,m)}let M;this.getUniforms=function(){return M===void 0&&W(this),M};let w;this.getAttributes=function(){return w===void 0&&W(this),w};let k=t.rendererExtensionParallelShaderCompile===!1;return this.isReady=function(){return k===!1&&(k=s.getProgramParameter(m,Iw)),k},this.destroy=function(){i.releaseStatesOfProgram(this),s.deleteProgram(m),this.program=void 0},this.type=t.shaderType,this.name=t.shaderName,this.id=Uw++,this.cacheKey=e,this.usedTimes=1,this.program=m,this.vertexShader=A,this.fragmentShader=T,this}var Qw=0,Nc=class{constructor(){this.shaderCache=new Map,this.materialCache=new Map}update(e){let t=e.vertexShader,i=e.fragmentShader,s=this._getShaderStage(t),r=this._getShaderStage(i),o=this._getShaderCacheForMaterial(e);return o.has(s)===!1&&(o.add(s),s.usedTimes++),o.has(r)===!1&&(o.add(r),r.usedTimes++),this}remove(e){let t=this.materialCache.get(e);for(let i of t)i.usedTimes--,i.usedTimes===0&&this.shaderCache.delete(i.code);return this.materialCache.delete(e),this}getVertexShaderID(e){return this._getShaderStage(e.vertexShader).id}getFragmentShaderID(e){return this._getShaderStage(e.fragmentShader).id}dispose(){this.shaderCache.clear(),this.materialCache.clear()}_getShaderCacheForMaterial(e){let t=this.materialCache,i=t.get(e);return i===void 0&&(i=new Set,t.set(e,i)),i}_getShaderStage(e){let t=this.shaderCache,i=t.get(e);return i===void 0&&(i=new Dc(e),t.set(e,i)),i}},Dc=class{constructor(e){this.id=Qw++,this.code=e,this.usedTimes=0}};function eE(n,e,t,i,s,r,o){let a=new Jo,l=new Nc,c=[],h=s.isWebGL2,u=s.logarithmicDepthBuffer,f=s.vertexTextures,d=s.precision,g={MeshDepthMaterial:"depth",MeshDistanceMaterial:"distanceRGBA",MeshNormalMaterial:"normal",MeshBasicMaterial:"basic",MeshLambertMaterial:"lambert",MeshPhongMaterial:"phong",MeshToonMaterial:"toon",MeshStandardMaterial:"physical",MeshPhysicalMaterial:"physical",MeshMatcapMaterial:"matcap",LineBasicMaterial:"basic",LineDashedMaterial:"dashed",PointsMaterial:"points",ShadowMaterial:"shadow",SpriteMaterial:"sprite"};function _(M){return M===0?"uv":`uv${M}`}function m(M,w,k,Z,ne){let L=Z.fog,B=ne.geometry,V=M.isMeshStandardMaterial?Z.environment:null,q=(M.isMeshStandardMaterial?t:e).get(M.envMap||V),G=q&&q.mapping===sa?q.image.height:null,H=g[M.type];M.precision!==null&&(d=s.getMaxPrecision(M.precision),d!==M.precision&&console.warn("THREE.WebGLProgram.getParameters:",M.precision,"not supported, using",d,"instead."));let $=B.morphAttributes.position||B.morphAttributes.normal||B.morphAttributes.color,Q=$!==void 0?$.length:0,ce=0;B.morphAttributes.position!==void 0&&(ce=1),B.morphAttributes.normal!==void 0&&(ce=2),B.morphAttributes.color!==void 0&&(ce=3);let z,X,ae,ge;if(H){let At=pn[H];z=At.vertexShader,X=At.fragmentShader}else z=M.vertexShader,X=M.fragmentShader,l.update(M),ae=l.getVertexShaderID(M),ge=l.getFragmentShaderID(M);let me=n.getRenderTarget(),Ce=ne.isInstancedMesh===!0,Pe=ne.isBatchedMesh===!0,Se=!!M.map,He=!!M.matcap,U=!!q,Tt=!!M.aoMap,ye=!!M.lightMap,Te=!!M.bumpMap,fe=!!M.normalMap,nt=!!M.displacementMap,Ue=!!M.emissiveMap,S=!!M.metalnessMap,y=!!M.roughnessMap,D=M.anisotropy>0,K=M.clearcoat>0,J=M.iridescence>0,j=M.sheen>0,de=M.transmission>0,re=D&&!!M.anisotropyMap,he=K&&!!M.clearcoatMap,Me=K&&!!M.clearcoatNormalMap,Ne=K&&!!M.clearcoatRoughnessMap,Y=J&&!!M.iridescenceMap,Xe=J&&!!M.iridescenceThicknessMap,ke=j&&!!M.sheenColorMap,be=j&&!!M.sheenRoughnessMap,_e=!!M.specularMap,ue=!!M.specularColorMap,Le=!!M.specularIntensityMap,qe=de&&!!M.transmissionMap,st=de&&!!M.thicknessMap,Oe=!!M.gradientMap,ee=!!M.alphaMap,C=M.alphaTest>0,ie=!!M.alphaHash,se=!!M.extensions,we=!!B.attributes.uv1,xe=!!B.attributes.uv2,Je=!!B.attributes.uv3,$e=si;return M.toneMapped&&(me===null||me.isXRRenderTarget===!0)&&($e=n.toneMapping),{isWebGL2:h,shaderID:H,shaderType:M.type,shaderName:M.name,vertexShader:z,fragmentShader:X,defines:M.defines,customVertexShaderID:ae,customFragmentShaderID:ge,isRawShaderMaterial:M.isRawShaderMaterial===!0,glslVersion:M.glslVersion,precision:d,batching:Pe,instancing:Ce,instancingColor:Ce&&ne.instanceColor!==null,supportsVertexTextures:f,outputColorSpace:me===null?n.outputColorSpace:me.isXRRenderTarget===!0?me.texture.colorSpace:On,map:Se,matcap:He,envMap:U,envMapMode:U&&q.mapping,envMapCubeUVHeight:G,aoMap:Tt,lightMap:ye,bumpMap:Te,normalMap:fe,displacementMap:f&&nt,emissiveMap:Ue,normalMapObjectSpace:fe&&M.normalMapType===yv,normalMapTangentSpace:fe&&M.normalMapType===_v,metalnessMap:S,roughnessMap:y,anisotropy:D,anisotropyMap:re,clearcoat:K,clearcoatMap:he,clearcoatNormalMap:Me,clearcoatRoughnessMap:Ne,iridescence:J,iridescenceMap:Y,iridescenceThicknessMap:Xe,sheen:j,sheenColorMap:ke,sheenRoughnessMap:be,specularMap:_e,specularColorMap:ue,specularIntensityMap:Le,transmission:de,transmissionMap:qe,thicknessMap:st,gradientMap:Oe,opaque:M.transparent===!1&&M.blending===Ts,alphaMap:ee,alphaTest:C,alphaHash:ie,combine:M.combine,mapUv:Se&&_(M.map.channel),aoMapUv:Tt&&_(M.aoMap.channel),lightMapUv:ye&&_(M.lightMap.channel),bumpMapUv:Te&&_(M.bumpMap.channel),normalMapUv:fe&&_(M.normalMap.channel),displacementMapUv:nt&&_(M.displacementMap.channel),emissiveMapUv:Ue&&_(M.emissiveMap.channel),metalnessMapUv:S&&_(M.metalnessMap.channel),roughnessMapUv:y&&_(M.roughnessMap.channel),anisotropyMapUv:re&&_(M.anisotropyMap.channel),clearcoatMapUv:he&&_(M.clearcoatMap.channel),clearcoatNormalMapUv:Me&&_(M.clearcoatNormalMap.channel),clearcoatRoughnessMapUv:Ne&&_(M.clearcoatRoughnessMap.channel),iridescenceMapUv:Y&&_(M.iridescenceMap.channel),iridescenceThicknessMapUv:Xe&&_(M.iridescenceThicknessMap.channel),sheenColorMapUv:ke&&_(M.sheenColorMap.channel),sheenRoughnessMapUv:be&&_(M.sheenRoughnessMap.channel),specularMapUv:_e&&_(M.specularMap.channel),specularColorMapUv:ue&&_(M.specularColorMap.channel),specularIntensityMapUv:Le&&_(M.specularIntensityMap.channel),transmissionMapUv:qe&&_(M.transmissionMap.channel),thicknessMapUv:st&&_(M.thicknessMap.channel),alphaMapUv:ee&&_(M.alphaMap.channel),vertexTangents:!!B.attributes.tangent&&(fe||D),vertexColors:M.vertexColors,vertexAlphas:M.vertexColors===!0&&!!B.attributes.color&&B.attributes.color.itemSize===4,vertexUv1s:we,vertexUv2s:xe,vertexUv3s:Je,pointsUvs:ne.isPoints===!0&&!!B.attributes.uv&&(Se||ee),fog:!!L,useFog:M.fog===!0,fogExp2:L&&L.isFogExp2,flatShading:M.flatShading===!0,sizeAttenuation:M.sizeAttenuation===!0,logarithmicDepthBuffer:u,skinning:ne.isSkinnedMesh===!0,morphTargets:B.morphAttributes.position!==void 0,morphNormals:B.morphAttributes.normal!==void 0,morphColors:B.morphAttributes.color!==void 0,morphTargetsCount:Q,morphTextureStride:ce,numDirLights:w.directional.length,numPointLights:w.point.length,numSpotLights:w.spot.length,numSpotLightMaps:w.spotLightMap.length,numRectAreaLights:w.rectArea.length,numHemiLights:w.hemi.length,numDirLightShadows:w.directionalShadowMap.length,numPointLightShadows:w.pointShadowMap.length,numSpotLightShadows:w.spotShadowMap.length,numSpotLightShadowsWithMaps:w.numSpotLightShadowsWithMaps,numLightProbes:w.numLightProbes,numClippingPlanes:o.numPlanes,numClipIntersection:o.numIntersection,dithering:M.dithering,shadowMapEnabled:n.shadowMap.enabled&&k.length>0,shadowMapType:n.shadowMap.type,toneMapping:$e,useLegacyLights:n._useLegacyLights,decodeVideoTexture:Se&&M.map.isVideoTexture===!0&&Ye.getTransfer(M.map.colorSpace)===et,premultipliedAlpha:M.premultipliedAlpha,doubleSided:M.side===Un,flipSided:M.side===Bt,useDepthPacking:M.depthPacking>=0,depthPacking:M.depthPacking||0,index0AttributeName:M.index0AttributeName,extensionDerivatives:se&&M.extensions.derivatives===!0,extensionFragDepth:se&&M.extensions.fragDepth===!0,extensionDrawBuffers:se&&M.extensions.drawBuffers===!0,extensionShaderTextureLOD:se&&M.extensions.shaderTextureLOD===!0,extensionClipCullDistance:se&&M.extensions.clipCullDistance&&i.has("WEBGL_clip_cull_distance"),rendererExtensionFragDepth:h||i.has("EXT_frag_depth"),rendererExtensionDrawBuffers:h||i.has("WEBGL_draw_buffers"),rendererExtensionShaderTextureLod:h||i.has("EXT_shader_texture_lod"),rendererExtensionParallelShaderCompile:i.has("KHR_parallel_shader_compile"),customProgramCacheKey:M.customProgramCacheKey()}}function p(M){let w=[];if(M.shaderID?w.push(M.shaderID):(w.push(M.customVertexShaderID),w.push(M.customFragmentShaderID)),M.defines!==void 0)for(let k in M.defines)w.push(k),w.push(M.defines[k]);return M.isRawShaderMaterial===!1&&(E(w,M),x(w,M),w.push(n.outputColorSpace)),w.push(M.customProgramCacheKey),w.join()}function E(M,w){M.push(w.precision),M.push(w.outputColorSpace),M.push(w.envMapMode),M.push(w.envMapCubeUVHeight),M.push(w.mapUv),M.push(w.alphaMapUv),M.push(w.lightMapUv),M.push(w.aoMapUv),M.push(w.bumpMapUv),M.push(w.normalMapUv),M.push(w.displacementMapUv),M.push(w.emissiveMapUv),M.push(w.metalnessMapUv),M.push(w.roughnessMapUv),M.push(w.anisotropyMapUv),M.push(w.clearcoatMapUv),M.push(w.clearcoatNormalMapUv),M.push(w.clearcoatRoughnessMapUv),M.push(w.iridescenceMapUv),M.push(w.iridescenceThicknessMapUv),M.push(w.sheenColorMapUv),M.push(w.sheenRoughnessMapUv),M.push(w.specularMapUv),M.push(w.specularColorMapUv),M.push(w.specularIntensityMapUv),M.push(w.transmissionMapUv),M.push(w.thicknessMapUv),M.push(w.combine),M.push(w.fogExp2),M.push(w.sizeAttenuation),M.push(w.morphTargetsCount),M.push(w.morphAttributeCount),M.push(w.numDirLights),M.push(w.numPointLights),M.push(w.numSpotLights),M.push(w.numSpotLightMaps),M.push(w.numHemiLights),M.push(w.numRectAreaLights),M.push(w.numDirLightShadows),M.push(w.numPointLightShadows),M.push(w.numSpotLightShadows),M.push(w.numSpotLightShadowsWithMaps),M.push(w.numLightProbes),M.push(w.shadowMapType),M.push(w.toneMapping),M.push(w.numClippingPlanes),M.push(w.numClipIntersection),M.push(w.depthPacking)}function x(M,w){a.disableAll(),w.isWebGL2&&a.enable(0),w.supportsVertexTextures&&a.enable(1),w.instancing&&a.enable(2),w.instancingColor&&a.enable(3),w.matcap&&a.enable(4),w.envMap&&a.enable(5),w.normalMapObjectSpace&&a.enable(6),w.normalMapTangentSpace&&a.enable(7),w.clearcoat&&a.enable(8),w.iridescence&&a.enable(9),w.alphaTest&&a.enable(10),w.vertexColors&&a.enable(11),w.vertexAlphas&&a.enable(12),w.vertexUv1s&&a.enable(13),w.vertexUv2s&&a.enable(14),w.vertexUv3s&&a.enable(15),w.vertexTangents&&a.enable(16),w.anisotropy&&a.enable(17),w.alphaHash&&a.enable(18),w.batching&&a.enable(19),M.push(a.mask),a.disableAll(),w.fog&&a.enable(0),w.useFog&&a.enable(1),w.flatShading&&a.enable(2),w.logarithmicDepthBuffer&&a.enable(3),w.skinning&&a.enable(4),w.morphTargets&&a.enable(5),w.morphNormals&&a.enable(6),w.morphColors&&a.enable(7),w.premultipliedAlpha&&a.enable(8),w.shadowMapEnabled&&a.enable(9),w.useLegacyLights&&a.enable(10),w.doubleSided&&a.enable(11),w.flipSided&&a.enable(12),w.useDepthPacking&&a.enable(13),w.dithering&&a.enable(14),w.transmission&&a.enable(15),w.sheen&&a.enable(16),w.opaque&&a.enable(17),w.pointsUvs&&a.enable(18),w.decodeVideoTexture&&a.enable(19),M.push(a.mask)}function b(M){let w=g[M.type],k;if(w){let Z=pn[w];k=Gv.clone(Z.uniforms)}else k=M.uniforms;return k}function P(M,w){let k;for(let Z=0,ne=c.length;Z<ne;Z++){let L=c[Z];if(L.cacheKey===w){k=L,++k.usedTimes;break}}return k===void 0&&(k=new jw(n,w,M,r),c.push(k)),k}function A(M){if(--M.usedTimes===0){let w=c.indexOf(M);c[w]=c[c.length-1],c.pop(),M.destroy()}}function T(M){l.remove(M)}function W(){l.dispose()}return{getParameters:m,getProgramCacheKey:p,getUniforms:b,acquireProgram:P,releaseProgram:A,releaseShaderCache:T,programs:c,dispose:W}}function tE(){let n=new WeakMap;function e(r){let o=n.get(r);return o===void 0&&(o={},n.set(r,o)),o}function t(r){n.delete(r)}function i(r,o,a){n.get(r)[o]=a}function s(){n=new WeakMap}return{get:e,remove:t,update:i,dispose:s}}function nE(n,e){return n.groupOrder!==e.groupOrder?n.groupOrder-e.groupOrder:n.renderOrder!==e.renderOrder?n.renderOrder-e.renderOrder:n.material.id!==e.material.id?n.material.id-e.material.id:n.z!==e.z?n.z-e.z:n.id-e.id}function um(n,e){return n.groupOrder!==e.groupOrder?n.groupOrder-e.groupOrder:n.renderOrder!==e.renderOrder?n.renderOrder-e.renderOrder:n.z!==e.z?e.z-n.z:n.id-e.id}function fm(){let n=[],e=0,t=[],i=[],s=[];function r(){e=0,t.length=0,i.length=0,s.length=0}function o(u,f,d,g,_,m){let p=n[e];return p===void 0?(p={id:u.id,object:u,geometry:f,material:d,groupOrder:g,renderOrder:u.renderOrder,z:_,group:m},n[e]=p):(p.id=u.id,p.object=u,p.geometry=f,p.material=d,p.groupOrder=g,p.renderOrder=u.renderOrder,p.z=_,p.group=m),e++,p}function a(u,f,d,g,_,m){let p=o(u,f,d,g,_,m);d.transmission>0?i.push(p):d.transparent===!0?s.push(p):t.push(p)}function l(u,f,d,g,_,m){let p=o(u,f,d,g,_,m);d.transmission>0?i.unshift(p):d.transparent===!0?s.unshift(p):t.unshift(p)}function c(u,f){t.length>1&&t.sort(u||nE),i.length>1&&i.sort(f||um),s.length>1&&s.sort(f||um)}function h(){for(let u=e,f=n.length;u<f;u++){let d=n[u];if(d.id===null)break;d.id=null,d.object=null,d.geometry=null,d.material=null,d.group=null}}return{opaque:t,transmissive:i,transparent:s,init:r,push:a,unshift:l,finish:h,sort:c}}function iE(){let n=new WeakMap;function e(i,s){let r=n.get(i),o;return r===void 0?(o=new fm,n.set(i,[o])):s>=r.length?(o=new fm,r.push(o)):o=r[s],o}function t(){n=new WeakMap}return{get:e,dispose:t}}function sE(){let n={};return{get:function(e){if(n[e.id]!==void 0)return n[e.id];let t;switch(e.type){case"DirectionalLight":t={direction:new R,color:new We};break;case"SpotLight":t={position:new R,direction:new R,color:new We,distance:0,coneCos:0,penumbraCos:0,decay:0};break;case"PointLight":t={position:new R,color:new We,distance:0,decay:0};break;case"HemisphereLight":t={direction:new R,skyColor:new We,groundColor:new We};break;case"RectAreaLight":t={color:new We,position:new R,halfWidth:new R,halfHeight:new R};break}return n[e.id]=t,t}}}function rE(){let n={};return{get:function(e){if(n[e.id]!==void 0)return n[e.id];let t;switch(e.type){case"DirectionalLight":t={shadowBias:0,shadowNormalBias:0,shadowRadius:1,shadowMapSize:new Ze};break;case"SpotLight":t={shadowBias:0,shadowNormalBias:0,shadowRadius:1,shadowMapSize:new Ze};break;case"PointLight":t={shadowBias:0,shadowNormalBias:0,shadowRadius:1,shadowMapSize:new Ze,shadowCameraNear:1,shadowCameraFar:1e3};break}return n[e.id]=t,t}}}var oE=0;function aE(n,e){return(e.castShadow?2:0)-(n.castShadow?2:0)+(e.map?1:0)-(n.map?1:0)}function lE(n,e){let t=new sE,i=rE(),s={version:0,hash:{directionalLength:-1,pointLength:-1,spotLength:-1,rectAreaLength:-1,hemiLength:-1,numDirectionalShadows:-1,numPointShadows:-1,numSpotShadows:-1,numSpotMaps:-1,numLightProbes:-1},ambient:[0,0,0],probe:[],directional:[],directionalShadow:[],directionalShadowMap:[],directionalShadowMatrix:[],spot:[],spotLightMap:[],spotShadow:[],spotShadowMap:[],spotLightMatrix:[],rectArea:[],rectAreaLTC1:null,rectAreaLTC2:null,point:[],pointShadow:[],pointShadowMap:[],pointShadowMatrix:[],hemi:[],numSpotLightShadowsWithMaps:0,numLightProbes:0};for(let h=0;h<9;h++)s.probe.push(new R);let r=new R,o=new Et,a=new Et;function l(h,u){let f=0,d=0,g=0;for(let Z=0;Z<9;Z++)s.probe[Z].set(0,0,0);let _=0,m=0,p=0,E=0,x=0,b=0,P=0,A=0,T=0,W=0,M=0;h.sort(aE);let w=u===!0?Math.PI:1;for(let Z=0,ne=h.length;Z<ne;Z++){let L=h[Z],B=L.color,V=L.intensity,q=L.distance,G=L.shadow&&L.shadow.map?L.shadow.map.texture:null;if(L.isAmbientLight)f+=B.r*V*w,d+=B.g*V*w,g+=B.b*V*w;else if(L.isLightProbe){for(let H=0;H<9;H++)s.probe[H].addScaledVector(L.sh.coefficients[H],V);M++}else if(L.isDirectionalLight){let H=t.get(L);if(H.color.copy(L.color).multiplyScalar(L.intensity*w),L.castShadow){let $=L.shadow,Q=i.get(L);Q.shadowBias=$.bias,Q.shadowNormalBias=$.normalBias,Q.shadowRadius=$.radius,Q.shadowMapSize=$.mapSize,s.directionalShadow[_]=Q,s.directionalShadowMap[_]=G,s.directionalShadowMatrix[_]=L.shadow.matrix,b++}s.directional[_]=H,_++}else if(L.isSpotLight){let H=t.get(L);H.position.setFromMatrixPosition(L.matrixWorld),H.color.copy(B).multiplyScalar(V*w),H.distance=q,H.coneCos=Math.cos(L.angle),H.penumbraCos=Math.cos(L.angle*(1-L.penumbra)),H.decay=L.decay,s.spot[p]=H;let $=L.shadow;if(L.map&&(s.spotLightMap[T]=L.map,T++,$.updateMatrices(L),L.castShadow&&W++),s.spotLightMatrix[p]=$.matrix,L.castShadow){let Q=i.get(L);Q.shadowBias=$.bias,Q.shadowNormalBias=$.normalBias,Q.shadowRadius=$.radius,Q.shadowMapSize=$.mapSize,s.spotShadow[p]=Q,s.spotShadowMap[p]=G,A++}p++}else if(L.isRectAreaLight){let H=t.get(L);H.color.copy(B).multiplyScalar(V),H.halfWidth.set(L.width*.5,0,0),H.halfHeight.set(0,L.height*.5,0),s.rectArea[E]=H,E++}else if(L.isPointLight){let H=t.get(L);if(H.color.copy(L.color).multiplyScalar(L.intensity*w),H.distance=L.distance,H.decay=L.decay,L.castShadow){let $=L.shadow,Q=i.get(L);Q.shadowBias=$.bias,Q.shadowNormalBias=$.normalBias,Q.shadowRadius=$.radius,Q.shadowMapSize=$.mapSize,Q.shadowCameraNear=$.camera.near,Q.shadowCameraFar=$.camera.far,s.pointShadow[m]=Q,s.pointShadowMap[m]=G,s.pointShadowMatrix[m]=L.shadow.matrix,P++}s.point[m]=H,m++}else if(L.isHemisphereLight){let H=t.get(L);H.skyColor.copy(L.color).multiplyScalar(V*w),H.groundColor.copy(L.groundColor).multiplyScalar(V*w),s.hemi[x]=H,x++}}E>0&&(e.isWebGL2?n.has("OES_texture_float_linear")===!0?(s.rectAreaLTC1=te.LTC_FLOAT_1,s.rectAreaLTC2=te.LTC_FLOAT_2):(s.rectAreaLTC1=te.LTC_HALF_1,s.rectAreaLTC2=te.LTC_HALF_2):n.has("OES_texture_float_linear")===!0?(s.rectAreaLTC1=te.LTC_FLOAT_1,s.rectAreaLTC2=te.LTC_FLOAT_2):n.has("OES_texture_half_float_linear")===!0?(s.rectAreaLTC1=te.LTC_HALF_1,s.rectAreaLTC2=te.LTC_HALF_2):console.error("THREE.WebGLRenderer: Unable to use RectAreaLight. Missing WebGL extensions.")),s.ambient[0]=f,s.ambient[1]=d,s.ambient[2]=g;let k=s.hash;(k.directionalLength!==_||k.pointLength!==m||k.spotLength!==p||k.rectAreaLength!==E||k.hemiLength!==x||k.numDirectionalShadows!==b||k.numPointShadows!==P||k.numSpotShadows!==A||k.numSpotMaps!==T||k.numLightProbes!==M)&&(s.directional.length=_,s.spot.length=p,s.rectArea.length=E,s.point.length=m,s.hemi.length=x,s.directionalShadow.length=b,s.directionalShadowMap.length=b,s.pointShadow.length=P,s.pointShadowMap.length=P,s.spotShadow.length=A,s.spotShadowMap.length=A,s.directionalShadowMatrix.length=b,s.pointShadowMatrix.length=P,s.spotLightMatrix.length=A+T-W,s.spotLightMap.length=T,s.numSpotLightShadowsWithMaps=W,s.numLightProbes=M,k.directionalLength=_,k.pointLength=m,k.spotLength=p,k.rectAreaLength=E,k.hemiLength=x,k.numDirectionalShadows=b,k.numPointShadows=P,k.numSpotShadows=A,k.numSpotMaps=T,k.numLightProbes=M,s.version=oE++)}function c(h,u){let f=0,d=0,g=0,_=0,m=0,p=u.matrixWorldInverse;for(let E=0,x=h.length;E<x;E++){let b=h[E];if(b.isDirectionalLight){let P=s.directional[f];P.direction.setFromMatrixPosition(b.matrixWorld),r.setFromMatrixPosition(b.target.matrixWorld),P.direction.sub(r),P.direction.transformDirection(p),f++}else if(b.isSpotLight){let P=s.spot[g];P.position.setFromMatrixPosition(b.matrixWorld),P.position.applyMatrix4(p),P.direction.setFromMatrixPosition(b.matrixWorld),r.setFromMatrixPosition(b.target.matrixWorld),P.direction.sub(r),P.direction.transformDirection(p),g++}else if(b.isRectAreaLight){let P=s.rectArea[_];P.position.setFromMatrixPosition(b.matrixWorld),P.position.applyMatrix4(p),a.identity(),o.copy(b.matrixWorld),o.premultiply(p),a.extractRotation(o),P.halfWidth.set(b.width*.5,0,0),P.halfHeight.set(0,b.height*.5,0),P.halfWidth.applyMatrix4(a),P.halfHeight.applyMatrix4(a),_++}else if(b.isPointLight){let P=s.point[d];P.position.setFromMatrixPosition(b.matrixWorld),P.position.applyMatrix4(p),d++}else if(b.isHemisphereLight){let P=s.hemi[m];P.direction.setFromMatrixPosition(b.matrixWorld),P.direction.transformDirection(p),m++}}}return{setup:l,setupView:c,state:s}}function dm(n,e){let t=new lE(n,e),i=[],s=[];function r(){i.length=0,s.length=0}function o(u){i.push(u)}function a(u){s.push(u)}function l(u){t.setup(i,u)}function c(u){t.setupView(i,u)}return{init:r,state:{lightsArray:i,shadowsArray:s,lights:t},setupLights:l,setupLightsView:c,pushLight:o,pushShadow:a}}function cE(n,e){let t=new WeakMap;function i(r,o=0){let a=t.get(r),l;return a===void 0?(l=new dm(n,e),t.set(r,[l])):o>=a.length?(l=new dm(n,e),a.push(l)):l=a[o],l}function s(){t=new WeakMap}return{get:i,dispose:s}}var Oc=class extends Us{constructor(e){super(),this.isMeshDepthMaterial=!0,this.type="MeshDepthMaterial",this.depthPacking=mv,this.map=null,this.alphaMap=null,this.displacementMap=null,this.displacementScale=1,this.displacementBias=0,this.wireframe=!1,this.wireframeLinewidth=1,this.setValues(e)}copy(e){return super.copy(e),this.depthPacking=e.depthPacking,this.map=e.map,this.alphaMap=e.alphaMap,this.displacementMap=e.displacementMap,this.displacementScale=e.displacementScale,this.displacementBias=e.displacementBias,this.wireframe=e.wireframe,this.wireframeLinewidth=e.wireframeLinewidth,this}},Bc=class extends Us{constructor(e){super(),this.isMeshDistanceMaterial=!0,this.type="MeshDistanceMaterial",this.map=null,this.alphaMap=null,this.displacementMap=null,this.displacementScale=1,this.displacementBias=0,this.setValues(e)}copy(e){return super.copy(e),this.map=e.map,this.alphaMap=e.alphaMap,this.displacementMap=e.displacementMap,this.displacementScale=e.displacementScale,this.displacementBias=e.displacementBias,this}},hE=`void main() {
	gl_Position = vec4( position, 1.0 );
}`,uE=`uniform sampler2D shadow_pass;
uniform vec2 resolution;
uniform float radius;
#include <packing>
void main() {
	const float samples = float( VSM_SAMPLES );
	float mean = 0.0;
	float squared_mean = 0.0;
	float uvStride = samples <= 1.0 ? 0.0 : 2.0 / ( samples - 1.0 );
	float uvStart = samples <= 1.0 ? 0.0 : - 1.0;
	for ( float i = 0.0; i < samples; i ++ ) {
		float uvOffset = uvStart + i * uvStride;
		#ifdef HORIZONTAL_PASS
			vec2 distribution = unpackRGBATo2Half( texture2D( shadow_pass, ( gl_FragCoord.xy + vec2( uvOffset, 0.0 ) * radius ) / resolution ) );
			mean += distribution.x;
			squared_mean += distribution.y * distribution.y + distribution.x * distribution.x;
		#else
			float depth = unpackRGBAToDepth( texture2D( shadow_pass, ( gl_FragCoord.xy + vec2( 0.0, uvOffset ) * radius ) / resolution ) );
			mean += depth;
			squared_mean += depth * depth;
		#endif
	}
	mean = mean / samples;
	squared_mean = squared_mean / samples;
	float std_dev = sqrt( squared_mean - mean * mean );
	gl_FragColor = pack2HalfToRGBA( vec2( mean, std_dev ) );
}`;function fE(n,e,t){let i=new ta,s=new Ze,r=new Ze,o=new xt,a=new Oc({depthPacking:gv}),l=new Bc,c={},h=t.maxTextureSize,u={[oi]:Bt,[Bt]:oi,[Un]:Un},f=new Fn({defines:{VSM_SAMPLES:8},uniforms:{shadow_pass:{value:null},resolution:{value:new Ze},radius:{value:4}},vertexShader:hE,fragmentShader:uE}),d=f.clone();d.defines.HORIZONTAL_PASS=1;let g=new Di;g.setAttribute("position",new jt(new Float32Array([-1,-1,.5,3,-1,.5,-1,3,.5]),3));let _=new mn(g,f),m=this;this.enabled=!1,this.autoUpdate=!0,this.needsUpdate=!1,this.type=mm;let p=this.type;this.render=function(A,T,W){if(m.enabled===!1||m.autoUpdate===!1&&m.needsUpdate===!1||A.length===0)return;let M=n.getRenderTarget(),w=n.getActiveCubeFace(),k=n.getActiveMipmapLevel(),Z=n.state;Z.setBlending(ii),Z.buffers.color.setClear(1,1,1,1),Z.buffers.depth.setTest(!0),Z.setScissorTest(!1);let ne=p!==Ln&&this.type===Ln,L=p===Ln&&this.type!==Ln;for(let B=0,V=A.length;B<V;B++){let q=A[B],G=q.shadow;if(G===void 0){console.warn("THREE.WebGLShadowMap:",q,"has no shadow.");continue}if(G.autoUpdate===!1&&G.needsUpdate===!1)continue;s.copy(G.mapSize);let H=G.getFrameExtents();if(s.multiply(H),r.copy(G.mapSize),(s.x>h||s.y>h)&&(s.x>h&&(r.x=Math.floor(h/H.x),s.x=r.x*H.x,G.mapSize.x=r.x),s.y>h&&(r.y=Math.floor(h/H.y),s.y=r.y*H.y,G.mapSize.y=r.y)),G.map===null||ne===!0||L===!0){let Q=this.type!==Ln?{minFilter:Lt,magFilter:Lt}:{};G.map!==null&&G.map.dispose(),G.map=new Bn(s.x,s.y,Q),G.map.texture.name=q.name+".shadowMap",G.camera.updateProjectionMatrix()}n.setRenderTarget(G.map),n.clear();let $=G.getViewportCount();for(let Q=0;Q<$;Q++){let ce=G.getViewport(Q);o.set(r.x*ce.x,r.y*ce.y,r.x*ce.z,r.y*ce.w),Z.viewport(o),G.updateMatrices(q,Q),i=G.getFrustum(),b(T,W,G.camera,q,this.type)}G.isPointLightShadow!==!0&&this.type===Ln&&E(G,W),G.needsUpdate=!1}p=this.type,m.needsUpdate=!1,n.setRenderTarget(M,w,k)};function E(A,T){let W=e.update(_);f.defines.VSM_SAMPLES!==A.blurSamples&&(f.defines.VSM_SAMPLES=A.blurSamples,d.defines.VSM_SAMPLES=A.blurSamples,f.needsUpdate=!0,d.needsUpdate=!0),A.mapPass===null&&(A.mapPass=new Bn(s.x,s.y)),f.uniforms.shadow_pass.value=A.map.texture,f.uniforms.resolution.value=A.mapSize,f.uniforms.radius.value=A.radius,n.setRenderTarget(A.mapPass),n.clear(),n.renderBufferDirect(T,null,W,f,_,null),d.uniforms.shadow_pass.value=A.mapPass.texture,d.uniforms.resolution.value=A.mapSize,d.uniforms.radius.value=A.radius,n.setRenderTarget(A.map),n.clear(),n.renderBufferDirect(T,null,W,d,_,null)}function x(A,T,W,M){let w=null,k=W.isPointLight===!0?A.customDistanceMaterial:A.customDepthMaterial;if(k!==void 0)w=k;else if(w=W.isPointLight===!0?l:a,n.localClippingEnabled&&T.clipShadows===!0&&Array.isArray(T.clippingPlanes)&&T.clippingPlanes.length!==0||T.displacementMap&&T.displacementScale!==0||T.alphaMap&&T.alphaTest>0||T.map&&T.alphaTest>0){let Z=w.uuid,ne=T.uuid,L=c[Z];L===void 0&&(L={},c[Z]=L);let B=L[ne];B===void 0&&(B=w.clone(),L[ne]=B,T.addEventListener("dispose",P)),w=B}if(w.visible=T.visible,w.wireframe=T.wireframe,M===Ln?w.side=T.shadowSide!==null?T.shadowSide:T.side:w.side=T.shadowSide!==null?T.shadowSide:u[T.side],w.alphaMap=T.alphaMap,w.alphaTest=T.alphaTest,w.map=T.map,w.clipShadows=T.clipShadows,w.clippingPlanes=T.clippingPlanes,w.clipIntersection=T.clipIntersection,w.displacementMap=T.displacementMap,w.displacementScale=T.displacementScale,w.displacementBias=T.displacementBias,w.wireframeLinewidth=T.wireframeLinewidth,w.linewidth=T.linewidth,W.isPointLight===!0&&w.isMeshDistanceMaterial===!0){let Z=n.properties.get(w);Z.light=W}return w}function b(A,T,W,M,w){if(A.visible===!1)return;if(A.layers.test(T.layers)&&(A.isMesh||A.isLine||A.isPoints)&&(A.castShadow||A.receiveShadow&&w===Ln)&&(!A.frustumCulled||i.intersectsObject(A))){A.modelViewMatrix.multiplyMatrices(W.matrixWorldInverse,A.matrixWorld);let ne=e.update(A),L=A.material;if(Array.isArray(L)){let B=ne.groups;for(let V=0,q=B.length;V<q;V++){let G=B[V],H=L[G.materialIndex];if(H&&H.visible){let $=x(A,H,M,w);A.onBeforeShadow(n,A,T,W,ne,$,G),n.renderBufferDirect(W,null,ne,$,A,G),A.onAfterShadow(n,A,T,W,ne,$,G)}}}else if(L.visible){let B=x(A,L,M,w);A.onBeforeShadow(n,A,T,W,ne,B,null),n.renderBufferDirect(W,null,ne,B,A,null),A.onAfterShadow(n,A,T,W,ne,B,null)}}let Z=A.children;for(let ne=0,L=Z.length;ne<L;ne++)b(Z[ne],T,W,M,w)}function P(A){A.target.removeEventListener("dispose",P);for(let W in c){let M=c[W],w=A.target.uuid;w in M&&(M[w].dispose(),delete M[w])}}}function dE(n,e,t){let i=t.isWebGL2;function s(){let C=!1,ie=new xt,se=null,we=new xt(0,0,0,0);return{setMask:function(xe){se!==xe&&!C&&(n.colorMask(xe,xe,xe,xe),se=xe)},setLocked:function(xe){C=xe},setClear:function(xe,Je,$e,dt,At){At===!0&&(xe*=dt,Je*=dt,$e*=dt),ie.set(xe,Je,$e,dt),we.equals(ie)===!1&&(n.clearColor(xe,Je,$e,dt),we.copy(ie))},reset:function(){C=!1,se=null,we.set(-1,0,0,0)}}}function r(){let C=!1,ie=null,se=null,we=null;return{setTest:function(xe){xe?Pe(n.DEPTH_TEST):Se(n.DEPTH_TEST)},setMask:function(xe){ie!==xe&&!C&&(n.depthMask(xe),ie=xe)},setFunc:function(xe){if(se!==xe){switch(xe){case qx:n.depthFunc(n.NEVER);break;case Xx:n.depthFunc(n.ALWAYS);break;case Yx:n.depthFunc(n.LESS);break;case Fo:n.depthFunc(n.LEQUAL);break;case Zx:n.depthFunc(n.EQUAL);break;case Jx:n.depthFunc(n.GEQUAL);break;case $x:n.depthFunc(n.GREATER);break;case Kx:n.depthFunc(n.NOTEQUAL);break;default:n.depthFunc(n.LEQUAL)}se=xe}},setLocked:function(xe){C=xe},setClear:function(xe){we!==xe&&(n.clearDepth(xe),we=xe)},reset:function(){C=!1,ie=null,se=null,we=null}}}function o(){let C=!1,ie=null,se=null,we=null,xe=null,Je=null,$e=null,dt=null,At=null;return{setTest:function(Ke){C||(Ke?Pe(n.STENCIL_TEST):Se(n.STENCIL_TEST))},setMask:function(Ke){ie!==Ke&&!C&&(n.stencilMask(Ke),ie=Ke)},setFunc:function(Ke,Ct,hn){(se!==Ke||we!==Ct||xe!==hn)&&(n.stencilFunc(Ke,Ct,hn),se=Ke,we=Ct,xe=hn)},setOp:function(Ke,Ct,hn){(Je!==Ke||$e!==Ct||dt!==hn)&&(n.stencilOp(Ke,Ct,hn),Je=Ke,$e=Ct,dt=hn)},setLocked:function(Ke){C=Ke},setClear:function(Ke){At!==Ke&&(n.clearStencil(Ke),At=Ke)},reset:function(){C=!1,ie=null,se=null,we=null,xe=null,Je=null,$e=null,dt=null,At=null}}}let a=new s,l=new r,c=new o,h=new WeakMap,u=new WeakMap,f={},d={},g=new WeakMap,_=[],m=null,p=!1,E=null,x=null,b=null,P=null,A=null,T=null,W=null,M=new We(0,0,0),w=0,k=!1,Z=null,ne=null,L=null,B=null,V=null,q=n.getParameter(n.MAX_COMBINED_TEXTURE_IMAGE_UNITS),G=!1,H=0,$=n.getParameter(n.VERSION);$.indexOf("WebGL")!==-1?(H=parseFloat(/^WebGL (\d)/.exec($)[1]),G=H>=1):$.indexOf("OpenGL ES")!==-1&&(H=parseFloat(/^OpenGL ES (\d)/.exec($)[1]),G=H>=2);let Q=null,ce={},z=n.getParameter(n.SCISSOR_BOX),X=n.getParameter(n.VIEWPORT),ae=new xt().fromArray(z),ge=new xt().fromArray(X);function me(C,ie,se,we){let xe=new Uint8Array(4),Je=n.createTexture();n.bindTexture(C,Je),n.texParameteri(C,n.TEXTURE_MIN_FILTER,n.NEAREST),n.texParameteri(C,n.TEXTURE_MAG_FILTER,n.NEAREST);for(let $e=0;$e<se;$e++)i&&(C===n.TEXTURE_3D||C===n.TEXTURE_2D_ARRAY)?n.texImage3D(ie,0,n.RGBA,1,1,we,0,n.RGBA,n.UNSIGNED_BYTE,xe):n.texImage2D(ie+$e,0,n.RGBA,1,1,0,n.RGBA,n.UNSIGNED_BYTE,xe);return Je}let Ce={};Ce[n.TEXTURE_2D]=me(n.TEXTURE_2D,n.TEXTURE_2D,1),Ce[n.TEXTURE_CUBE_MAP]=me(n.TEXTURE_CUBE_MAP,n.TEXTURE_CUBE_MAP_POSITIVE_X,6),i&&(Ce[n.TEXTURE_2D_ARRAY]=me(n.TEXTURE_2D_ARRAY,n.TEXTURE_2D_ARRAY,1,1),Ce[n.TEXTURE_3D]=me(n.TEXTURE_3D,n.TEXTURE_3D,1,1)),a.setClear(0,0,0,1),l.setClear(1),c.setClear(0),Pe(n.DEPTH_TEST),l.setFunc(Fo),Ue(!1),S(Xd),Pe(n.CULL_FACE),fe(ii);function Pe(C){f[C]!==!0&&(n.enable(C),f[C]=!0)}function Se(C){f[C]!==!1&&(n.disable(C),f[C]=!1)}function He(C,ie){return d[C]!==ie?(n.bindFramebuffer(C,ie),d[C]=ie,i&&(C===n.DRAW_FRAMEBUFFER&&(d[n.FRAMEBUFFER]=ie),C===n.FRAMEBUFFER&&(d[n.DRAW_FRAMEBUFFER]=ie)),!0):!1}function U(C,ie){let se=_,we=!1;if(C)if(se=g.get(ie),se===void 0&&(se=[],g.set(ie,se)),C.isWebGLMultipleRenderTargets){let xe=C.texture;if(se.length!==xe.length||se[0]!==n.COLOR_ATTACHMENT0){for(let Je=0,$e=xe.length;Je<$e;Je++)se[Je]=n.COLOR_ATTACHMENT0+Je;se.length=xe.length,we=!0}}else se[0]!==n.COLOR_ATTACHMENT0&&(se[0]=n.COLOR_ATTACHMENT0,we=!0);else se[0]!==n.BACK&&(se[0]=n.BACK,we=!0);we&&(t.isWebGL2?n.drawBuffers(se):e.get("WEBGL_draw_buffers").drawBuffersWEBGL(se))}function Tt(C){return m!==C?(n.useProgram(C),m=C,!0):!1}let ye={[Pi]:n.FUNC_ADD,[Px]:n.FUNC_SUBTRACT,[Lx]:n.FUNC_REVERSE_SUBTRACT};if(i)ye[$d]=n.MIN,ye[Kd]=n.MAX;else{let C=e.get("EXT_blend_minmax");C!==null&&(ye[$d]=C.MIN_EXT,ye[Kd]=C.MAX_EXT)}let Te={[Ix]:n.ZERO,[Ux]:n.ONE,[Nx]:n.SRC_COLOR,[mc]:n.SRC_ALPHA,[zx]:n.SRC_ALPHA_SATURATE,[Fx]:n.DST_COLOR,[Ox]:n.DST_ALPHA,[Dx]:n.ONE_MINUS_SRC_COLOR,[gc]:n.ONE_MINUS_SRC_ALPHA,[kx]:n.ONE_MINUS_DST_COLOR,[Bx]:n.ONE_MINUS_DST_ALPHA,[Vx]:n.CONSTANT_COLOR,[Hx]:n.ONE_MINUS_CONSTANT_COLOR,[Gx]:n.CONSTANT_ALPHA,[Wx]:n.ONE_MINUS_CONSTANT_ALPHA};function fe(C,ie,se,we,xe,Je,$e,dt,At,Ke){if(C===ii){p===!0&&(Se(n.BLEND),p=!1);return}if(p===!1&&(Pe(n.BLEND),p=!0),C!==Rx){if(C!==E||Ke!==k){if((x!==Pi||A!==Pi)&&(n.blendEquation(n.FUNC_ADD),x=Pi,A=Pi),Ke)switch(C){case Ts:n.blendFuncSeparate(n.ONE,n.ONE_MINUS_SRC_ALPHA,n.ONE,n.ONE_MINUS_SRC_ALPHA);break;case Yd:n.blendFunc(n.ONE,n.ONE);break;case Zd:n.blendFuncSeparate(n.ZERO,n.ONE_MINUS_SRC_COLOR,n.ZERO,n.ONE);break;case Jd:n.blendFuncSeparate(n.ZERO,n.SRC_COLOR,n.ZERO,n.SRC_ALPHA);break;default:console.error("THREE.WebGLState: Invalid blending: ",C);break}else switch(C){case Ts:n.blendFuncSeparate(n.SRC_ALPHA,n.ONE_MINUS_SRC_ALPHA,n.ONE,n.ONE_MINUS_SRC_ALPHA);break;case Yd:n.blendFunc(n.SRC_ALPHA,n.ONE);break;case Zd:n.blendFuncSeparate(n.ZERO,n.ONE_MINUS_SRC_COLOR,n.ZERO,n.ONE);break;case Jd:n.blendFunc(n.ZERO,n.SRC_COLOR);break;default:console.error("THREE.WebGLState: Invalid blending: ",C);break}b=null,P=null,T=null,W=null,M.set(0,0,0),w=0,E=C,k=Ke}return}xe=xe||ie,Je=Je||se,$e=$e||we,(ie!==x||xe!==A)&&(n.blendEquationSeparate(ye[ie],ye[xe]),x=ie,A=xe),(se!==b||we!==P||Je!==T||$e!==W)&&(n.blendFuncSeparate(Te[se],Te[we],Te[Je],Te[$e]),b=se,P=we,T=Je,W=$e),(dt.equals(M)===!1||At!==w)&&(n.blendColor(dt.r,dt.g,dt.b,At),M.copy(dt),w=At),E=C,k=!1}function nt(C,ie){C.side===Un?Se(n.CULL_FACE):Pe(n.CULL_FACE);let se=C.side===Bt;ie&&(se=!se),Ue(se),C.blending===Ts&&C.transparent===!1?fe(ii):fe(C.blending,C.blendEquation,C.blendSrc,C.blendDst,C.blendEquationAlpha,C.blendSrcAlpha,C.blendDstAlpha,C.blendColor,C.blendAlpha,C.premultipliedAlpha),l.setFunc(C.depthFunc),l.setTest(C.depthTest),l.setMask(C.depthWrite),a.setMask(C.colorWrite);let we=C.stencilWrite;c.setTest(we),we&&(c.setMask(C.stencilWriteMask),c.setFunc(C.stencilFunc,C.stencilRef,C.stencilFuncMask),c.setOp(C.stencilFail,C.stencilZFail,C.stencilZPass)),D(C.polygonOffset,C.polygonOffsetFactor,C.polygonOffsetUnits),C.alphaToCoverage===!0?Pe(n.SAMPLE_ALPHA_TO_COVERAGE):Se(n.SAMPLE_ALPHA_TO_COVERAGE)}function Ue(C){Z!==C&&(C?n.frontFace(n.CW):n.frontFace(n.CCW),Z=C)}function S(C){C!==Tx?(Pe(n.CULL_FACE),C!==ne&&(C===Xd?n.cullFace(n.BACK):C===Ax?n.cullFace(n.FRONT):n.cullFace(n.FRONT_AND_BACK))):Se(n.CULL_FACE),ne=C}function y(C){C!==L&&(G&&n.lineWidth(C),L=C)}function D(C,ie,se){C?(Pe(n.POLYGON_OFFSET_FILL),(B!==ie||V!==se)&&(n.polygonOffset(ie,se),B=ie,V=se)):Se(n.POLYGON_OFFSET_FILL)}function K(C){C?Pe(n.SCISSOR_TEST):Se(n.SCISSOR_TEST)}function J(C){C===void 0&&(C=n.TEXTURE0+q-1),Q!==C&&(n.activeTexture(C),Q=C)}function j(C,ie,se){se===void 0&&(Q===null?se=n.TEXTURE0+q-1:se=Q);let we=ce[se];we===void 0&&(we={type:void 0,texture:void 0},ce[se]=we),(we.type!==C||we.texture!==ie)&&(Q!==se&&(n.activeTexture(se),Q=se),n.bindTexture(C,ie||Ce[C]),we.type=C,we.texture=ie)}function de(){let C=ce[Q];C!==void 0&&C.type!==void 0&&(n.bindTexture(C.type,null),C.type=void 0,C.texture=void 0)}function re(){try{n.compressedTexImage2D.apply(n,arguments)}catch(C){console.error("THREE.WebGLState:",C)}}function he(){try{n.compressedTexImage3D.apply(n,arguments)}catch(C){console.error("THREE.WebGLState:",C)}}function Me(){try{n.texSubImage2D.apply(n,arguments)}catch(C){console.error("THREE.WebGLState:",C)}}function Ne(){try{n.texSubImage3D.apply(n,arguments)}catch(C){console.error("THREE.WebGLState:",C)}}function Y(){try{n.compressedTexSubImage2D.apply(n,arguments)}catch(C){console.error("THREE.WebGLState:",C)}}function Xe(){try{n.compressedTexSubImage3D.apply(n,arguments)}catch(C){console.error("THREE.WebGLState:",C)}}function ke(){try{n.texStorage2D.apply(n,arguments)}catch(C){console.error("THREE.WebGLState:",C)}}function be(){try{n.texStorage3D.apply(n,arguments)}catch(C){console.error("THREE.WebGLState:",C)}}function _e(){try{n.texImage2D.apply(n,arguments)}catch(C){console.error("THREE.WebGLState:",C)}}function ue(){try{n.texImage3D.apply(n,arguments)}catch(C){console.error("THREE.WebGLState:",C)}}function Le(C){ae.equals(C)===!1&&(n.scissor(C.x,C.y,C.z,C.w),ae.copy(C))}function qe(C){ge.equals(C)===!1&&(n.viewport(C.x,C.y,C.z,C.w),ge.copy(C))}function st(C,ie){let se=u.get(ie);se===void 0&&(se=new WeakMap,u.set(ie,se));let we=se.get(C);we===void 0&&(we=n.getUniformBlockIndex(ie,C.name),se.set(C,we))}function Oe(C,ie){let we=u.get(ie).get(C);h.get(ie)!==we&&(n.uniformBlockBinding(ie,we,C.__bindingPointIndex),h.set(ie,we))}function ee(){n.disable(n.BLEND),n.disable(n.CULL_FACE),n.disable(n.DEPTH_TEST),n.disable(n.POLYGON_OFFSET_FILL),n.disable(n.SCISSOR_TEST),n.disable(n.STENCIL_TEST),n.disable(n.SAMPLE_ALPHA_TO_COVERAGE),n.blendEquation(n.FUNC_ADD),n.blendFunc(n.ONE,n.ZERO),n.blendFuncSeparate(n.ONE,n.ZERO,n.ONE,n.ZERO),n.blendColor(0,0,0,0),n.colorMask(!0,!0,!0,!0),n.clearColor(0,0,0,0),n.depthMask(!0),n.depthFunc(n.LESS),n.clearDepth(1),n.stencilMask(4294967295),n.stencilFunc(n.ALWAYS,0,4294967295),n.stencilOp(n.KEEP,n.KEEP,n.KEEP),n.clearStencil(0),n.cullFace(n.BACK),n.frontFace(n.CCW),n.polygonOffset(0,0),n.activeTexture(n.TEXTURE0),n.bindFramebuffer(n.FRAMEBUFFER,null),i===!0&&(n.bindFramebuffer(n.DRAW_FRAMEBUFFER,null),n.bindFramebuffer(n.READ_FRAMEBUFFER,null)),n.useProgram(null),n.lineWidth(1),n.scissor(0,0,n.canvas.width,n.canvas.height),n.viewport(0,0,n.canvas.width,n.canvas.height),f={},Q=null,ce={},d={},g=new WeakMap,_=[],m=null,p=!1,E=null,x=null,b=null,P=null,A=null,T=null,W=null,M=new We(0,0,0),w=0,k=!1,Z=null,ne=null,L=null,B=null,V=null,ae.set(0,0,n.canvas.width,n.canvas.height),ge.set(0,0,n.canvas.width,n.canvas.height),a.reset(),l.reset(),c.reset()}return{buffers:{color:a,depth:l,stencil:c},enable:Pe,disable:Se,bindFramebuffer:He,drawBuffers:U,useProgram:Tt,setBlending:fe,setMaterial:nt,setFlipSided:Ue,setCullFace:S,setLineWidth:y,setPolygonOffset:D,setScissorTest:K,activeTexture:J,bindTexture:j,unbindTexture:de,compressedTexImage2D:re,compressedTexImage3D:he,texImage2D:_e,texImage3D:ue,updateUBOMapping:st,uniformBlockBinding:Oe,texStorage2D:ke,texStorage3D:be,texSubImage2D:Me,texSubImage3D:Ne,compressedTexSubImage2D:Y,compressedTexSubImage3D:Xe,scissor:Le,viewport:qe,reset:ee}}function pE(n,e,t,i,s,r,o){let a=s.isWebGL2,l=e.has("WEBGL_multisampled_render_to_texture")?e.get("WEBGL_multisampled_render_to_texture"):null,c=typeof navigator>"u"?!1:/OculusBrowser/g.test(navigator.userAgent),h=new WeakMap,u,f=new WeakMap,d=!1;try{d=typeof OffscreenCanvas<"u"&&new OffscreenCanvas(1,1).getContext("2d")!==null}catch{}function g(S,y){return d?new OffscreenCanvas(S,y):qo("canvas")}function _(S,y,D,K){let J=1;if((S.width>K||S.height>K)&&(J=K/Math.max(S.width,S.height)),J<1||y===!0)if(typeof HTMLImageElement<"u"&&S instanceof HTMLImageElement||typeof HTMLCanvasElement<"u"&&S instanceof HTMLCanvasElement||typeof ImageBitmap<"u"&&S instanceof ImageBitmap){let j=y?wc:Math.floor,de=j(J*S.width),re=j(J*S.height);u===void 0&&(u=g(de,re));let he=D?g(de,re):u;return he.width=de,he.height=re,he.getContext("2d").drawImage(S,0,0,de,re),console.warn("THREE.WebGLRenderer: Texture has been resized from ("+S.width+"x"+S.height+") to ("+de+"x"+re+")."),he}else return"data"in S&&console.warn("THREE.WebGLRenderer: Image in DataTexture is too big ("+S.width+"x"+S.height+")."),S;return S}function m(S){return Pp(S.width)&&Pp(S.height)}function p(S){return a?!1:S.wrapS!==rn||S.wrapT!==rn||S.minFilter!==Lt&&S.minFilter!==$t}function E(S,y){return S.generateMipmaps&&y&&S.minFilter!==Lt&&S.minFilter!==$t}function x(S){n.generateMipmap(S)}function b(S,y,D,K,J=!1){if(a===!1)return y;if(S!==null){if(n[S]!==void 0)return n[S];console.warn("THREE.WebGLRenderer: Attempt to use non-existing WebGL internal format '"+S+"'")}let j=y;if(y===n.RED&&(D===n.FLOAT&&(j=n.R32F),D===n.HALF_FLOAT&&(j=n.R16F),D===n.UNSIGNED_BYTE&&(j=n.R8)),y===n.RED_INTEGER&&(D===n.UNSIGNED_BYTE&&(j=n.R8UI),D===n.UNSIGNED_SHORT&&(j=n.R16UI),D===n.UNSIGNED_INT&&(j=n.R32UI),D===n.BYTE&&(j=n.R8I),D===n.SHORT&&(j=n.R16I),D===n.INT&&(j=n.R32I)),y===n.RG&&(D===n.FLOAT&&(j=n.RG32F),D===n.HALF_FLOAT&&(j=n.RG16F),D===n.UNSIGNED_BYTE&&(j=n.RG8)),y===n.RGBA){let de=J?Vo:Ye.getTransfer(K);D===n.FLOAT&&(j=n.RGBA32F),D===n.HALF_FLOAT&&(j=n.RGBA16F),D===n.UNSIGNED_BYTE&&(j=de===et?n.SRGB8_ALPHA8:n.RGBA8),D===n.UNSIGNED_SHORT_4_4_4_4&&(j=n.RGBA4),D===n.UNSIGNED_SHORT_5_5_5_1&&(j=n.RGB5_A1)}return(j===n.R16F||j===n.R32F||j===n.RG16F||j===n.RG32F||j===n.RGBA16F||j===n.RGBA32F)&&e.get("EXT_color_buffer_float"),j}function P(S,y,D){return E(S,D)===!0||S.isFramebufferTexture&&S.minFilter!==Lt&&S.minFilter!==$t?Math.log2(Math.max(y.width,y.height))+1:S.mipmaps!==void 0&&S.mipmaps.length>0?S.mipmaps.length:S.isCompressedTexture&&Array.isArray(S.image)?y.mipmaps.length:1}function A(S){return S===Lt||S===jd||S===Fl?n.NEAREST:n.LINEAR}function T(S){let y=S.target;y.removeEventListener("dispose",T),M(y),y.isVideoTexture&&h.delete(y)}function W(S){let y=S.target;y.removeEventListener("dispose",W),k(y)}function M(S){let y=i.get(S);if(y.__webglInit===void 0)return;let D=S.source,K=f.get(D);if(K){let J=K[y.__cacheKey];J.usedTimes--,J.usedTimes===0&&w(S),Object.keys(K).length===0&&f.delete(D)}i.remove(S)}function w(S){let y=i.get(S);n.deleteTexture(y.__webglTexture);let D=S.source,K=f.get(D);delete K[y.__cacheKey],o.memory.textures--}function k(S){let y=S.texture,D=i.get(S),K=i.get(y);if(K.__webglTexture!==void 0&&(n.deleteTexture(K.__webglTexture),o.memory.textures--),S.depthTexture&&S.depthTexture.dispose(),S.isWebGLCubeRenderTarget)for(let J=0;J<6;J++){if(Array.isArray(D.__webglFramebuffer[J]))for(let j=0;j<D.__webglFramebuffer[J].length;j++)n.deleteFramebuffer(D.__webglFramebuffer[J][j]);else n.deleteFramebuffer(D.__webglFramebuffer[J]);D.__webglDepthbuffer&&n.deleteRenderbuffer(D.__webglDepthbuffer[J])}else{if(Array.isArray(D.__webglFramebuffer))for(let J=0;J<D.__webglFramebuffer.length;J++)n.deleteFramebuffer(D.__webglFramebuffer[J]);else n.deleteFramebuffer(D.__webglFramebuffer);if(D.__webglDepthbuffer&&n.deleteRenderbuffer(D.__webglDepthbuffer),D.__webglMultisampledFramebuffer&&n.deleteFramebuffer(D.__webglMultisampledFramebuffer),D.__webglColorRenderbuffer)for(let J=0;J<D.__webglColorRenderbuffer.length;J++)D.__webglColorRenderbuffer[J]&&n.deleteRenderbuffer(D.__webglColorRenderbuffer[J]);D.__webglDepthRenderbuffer&&n.deleteRenderbuffer(D.__webglDepthRenderbuffer)}if(S.isWebGLMultipleRenderTargets)for(let J=0,j=y.length;J<j;J++){let de=i.get(y[J]);de.__webglTexture&&(n.deleteTexture(de.__webglTexture),o.memory.textures--),i.remove(y[J])}i.remove(y),i.remove(S)}let Z=0;function ne(){Z=0}function L(){let S=Z;return S>=s.maxTextures&&console.warn("THREE.WebGLTextures: Trying to use "+S+" texture units while this GPU supports only "+s.maxTextures),Z+=1,S}function B(S){let y=[];return y.push(S.wrapS),y.push(S.wrapT),y.push(S.wrapR||0),y.push(S.magFilter),y.push(S.minFilter),y.push(S.anisotropy),y.push(S.internalFormat),y.push(S.format),y.push(S.type),y.push(S.generateMipmaps),y.push(S.premultiplyAlpha),y.push(S.flipY),y.push(S.unpackAlignment),y.push(S.colorSpace),y.join()}function V(S,y){let D=i.get(S);if(S.isVideoTexture&&nt(S),S.isRenderTargetTexture===!1&&S.version>0&&D.__version!==S.version){let K=S.image;if(K===null)console.warn("THREE.WebGLRenderer: Texture marked for update but no image data found.");else if(K.complete===!1)console.warn("THREE.WebGLRenderer: Texture marked for update but image is incomplete");else{ae(D,S,y);return}}t.bindTexture(n.TEXTURE_2D,D.__webglTexture,n.TEXTURE0+y)}function q(S,y){let D=i.get(S);if(S.version>0&&D.__version!==S.version){ae(D,S,y);return}t.bindTexture(n.TEXTURE_2D_ARRAY,D.__webglTexture,n.TEXTURE0+y)}function G(S,y){let D=i.get(S);if(S.version>0&&D.__version!==S.version){ae(D,S,y);return}t.bindTexture(n.TEXTURE_3D,D.__webglTexture,n.TEXTURE0+y)}function H(S,y){let D=i.get(S);if(S.version>0&&D.__version!==S.version){ge(D,S,y);return}t.bindTexture(n.TEXTURE_CUBE_MAP,D.__webglTexture,n.TEXTURE0+y)}let $={[xc]:n.REPEAT,[rn]:n.CLAMP_TO_EDGE,[vc]:n.MIRRORED_REPEAT},Q={[Lt]:n.NEAREST,[jd]:n.NEAREST_MIPMAP_NEAREST,[Fl]:n.NEAREST_MIPMAP_LINEAR,[$t]:n.LINEAR,[ov]:n.LINEAR_MIPMAP_NEAREST,[vr]:n.LINEAR_MIPMAP_LINEAR},ce={[xv]:n.NEVER,[bv]:n.ALWAYS,[vv]:n.LESS,[Tm]:n.LEQUAL,[Mv]:n.EQUAL,[Ev]:n.GEQUAL,[Sv]:n.GREATER,[wv]:n.NOTEQUAL};function z(S,y,D){if(D?(n.texParameteri(S,n.TEXTURE_WRAP_S,$[y.wrapS]),n.texParameteri(S,n.TEXTURE_WRAP_T,$[y.wrapT]),(S===n.TEXTURE_3D||S===n.TEXTURE_2D_ARRAY)&&n.texParameteri(S,n.TEXTURE_WRAP_R,$[y.wrapR]),n.texParameteri(S,n.TEXTURE_MAG_FILTER,Q[y.magFilter]),n.texParameteri(S,n.TEXTURE_MIN_FILTER,Q[y.minFilter])):(n.texParameteri(S,n.TEXTURE_WRAP_S,n.CLAMP_TO_EDGE),n.texParameteri(S,n.TEXTURE_WRAP_T,n.CLAMP_TO_EDGE),(S===n.TEXTURE_3D||S===n.TEXTURE_2D_ARRAY)&&n.texParameteri(S,n.TEXTURE_WRAP_R,n.CLAMP_TO_EDGE),(y.wrapS!==rn||y.wrapT!==rn)&&console.warn("THREE.WebGLRenderer: Texture is not power of two. Texture.wrapS and Texture.wrapT should be set to THREE.ClampToEdgeWrapping."),n.texParameteri(S,n.TEXTURE_MAG_FILTER,A(y.magFilter)),n.texParameteri(S,n.TEXTURE_MIN_FILTER,A(y.minFilter)),y.minFilter!==Lt&&y.minFilter!==$t&&console.warn("THREE.WebGLRenderer: Texture is not power of two. Texture.minFilter should be set to THREE.NearestFilter or THREE.LinearFilter.")),y.compareFunction&&(n.texParameteri(S,n.TEXTURE_COMPARE_MODE,n.COMPARE_REF_TO_TEXTURE),n.texParameteri(S,n.TEXTURE_COMPARE_FUNC,ce[y.compareFunction])),e.has("EXT_texture_filter_anisotropic")===!0){let K=e.get("EXT_texture_filter_anisotropic");if(y.magFilter===Lt||y.minFilter!==Fl&&y.minFilter!==vr||y.type===ni&&e.has("OES_texture_float_linear")===!1||a===!1&&y.type===Mr&&e.has("OES_texture_half_float_linear")===!1)return;(y.anisotropy>1||i.get(y).__currentAnisotropy)&&(n.texParameterf(S,K.TEXTURE_MAX_ANISOTROPY_EXT,Math.min(y.anisotropy,s.getMaxAnisotropy())),i.get(y).__currentAnisotropy=y.anisotropy)}}function X(S,y){let D=!1;S.__webglInit===void 0&&(S.__webglInit=!0,y.addEventListener("dispose",T));let K=y.source,J=f.get(K);J===void 0&&(J={},f.set(K,J));let j=B(y);if(j!==S.__cacheKey){J[j]===void 0&&(J[j]={texture:n.createTexture(),usedTimes:0},o.memory.textures++,D=!0),J[j].usedTimes++;let de=J[S.__cacheKey];de!==void 0&&(J[S.__cacheKey].usedTimes--,de.usedTimes===0&&w(y)),S.__cacheKey=j,S.__webglTexture=J[j].texture}return D}function ae(S,y,D){let K=n.TEXTURE_2D;(y.isDataArrayTexture||y.isCompressedArrayTexture)&&(K=n.TEXTURE_2D_ARRAY),y.isData3DTexture&&(K=n.TEXTURE_3D);let J=X(S,y),j=y.source;t.bindTexture(K,S.__webglTexture,n.TEXTURE0+D);let de=i.get(j);if(j.version!==de.__version||J===!0){t.activeTexture(n.TEXTURE0+D);let re=Ye.getPrimaries(Ye.workingColorSpace),he=y.colorSpace===Kt?null:Ye.getPrimaries(y.colorSpace),Me=y.colorSpace===Kt||re===he?n.NONE:n.BROWSER_DEFAULT_WEBGL;n.pixelStorei(n.UNPACK_FLIP_Y_WEBGL,y.flipY),n.pixelStorei(n.UNPACK_PREMULTIPLY_ALPHA_WEBGL,y.premultiplyAlpha),n.pixelStorei(n.UNPACK_ALIGNMENT,y.unpackAlignment),n.pixelStorei(n.UNPACK_COLORSPACE_CONVERSION_WEBGL,Me);let Ne=p(y)&&m(y.image)===!1,Y=_(y.image,Ne,!1,s.maxTextureSize);Y=Ue(y,Y);let Xe=m(Y)||a,ke=r.convert(y.format,y.colorSpace),be=r.convert(y.type),_e=b(y.internalFormat,ke,be,y.colorSpace,y.isVideoTexture);z(K,y,Xe);let ue,Le=y.mipmaps,qe=a&&y.isVideoTexture!==!0&&_e!==Em,st=de.__version===void 0||J===!0,Oe=P(y,Y,Xe);if(y.isDepthTexture)_e=n.DEPTH_COMPONENT,a?y.type===ni?_e=n.DEPTH_COMPONENT32F:y.type===ti?_e=n.DEPTH_COMPONENT24:y.type===Ii?_e=n.DEPTH24_STENCIL8:_e=n.DEPTH_COMPONENT16:y.type===ni&&console.error("WebGLRenderer: Floating point depth texture requires WebGL2."),y.format===Ui&&_e===n.DEPTH_COMPONENT&&y.type!==Qc&&y.type!==ti&&(console.warn("THREE.WebGLRenderer: Use UnsignedShortType or UnsignedIntType for DepthFormat DepthTexture."),y.type=ti,be=r.convert(y.type)),y.format===Ls&&_e===n.DEPTH_COMPONENT&&(_e=n.DEPTH_STENCIL,y.type!==Ii&&(console.warn("THREE.WebGLRenderer: Use UnsignedInt248Type for DepthStencilFormat DepthTexture."),y.type=Ii,be=r.convert(y.type))),st&&(qe?t.texStorage2D(n.TEXTURE_2D,1,_e,Y.width,Y.height):t.texImage2D(n.TEXTURE_2D,0,_e,Y.width,Y.height,0,ke,be,null));else if(y.isDataTexture)if(Le.length>0&&Xe){qe&&st&&t.texStorage2D(n.TEXTURE_2D,Oe,_e,Le[0].width,Le[0].height);for(let ee=0,C=Le.length;ee<C;ee++)ue=Le[ee],qe?t.texSubImage2D(n.TEXTURE_2D,ee,0,0,ue.width,ue.height,ke,be,ue.data):t.texImage2D(n.TEXTURE_2D,ee,_e,ue.width,ue.height,0,ke,be,ue.data);y.generateMipmaps=!1}else qe?(st&&t.texStorage2D(n.TEXTURE_2D,Oe,_e,Y.width,Y.height),t.texSubImage2D(n.TEXTURE_2D,0,0,0,Y.width,Y.height,ke,be,Y.data)):t.texImage2D(n.TEXTURE_2D,0,_e,Y.width,Y.height,0,ke,be,Y.data);else if(y.isCompressedTexture)if(y.isCompressedArrayTexture){qe&&st&&t.texStorage3D(n.TEXTURE_2D_ARRAY,Oe,_e,Le[0].width,Le[0].height,Y.depth);for(let ee=0,C=Le.length;ee<C;ee++)ue=Le[ee],y.format!==on?ke!==null?qe?t.compressedTexSubImage3D(n.TEXTURE_2D_ARRAY,ee,0,0,0,ue.width,ue.height,Y.depth,ke,ue.data,0,0):t.compressedTexImage3D(n.TEXTURE_2D_ARRAY,ee,_e,ue.width,ue.height,Y.depth,0,ue.data,0,0):console.warn("THREE.WebGLRenderer: Attempt to load unsupported compressed texture format in .uploadTexture()"):qe?t.texSubImage3D(n.TEXTURE_2D_ARRAY,ee,0,0,0,ue.width,ue.height,Y.depth,ke,be,ue.data):t.texImage3D(n.TEXTURE_2D_ARRAY,ee,_e,ue.width,ue.height,Y.depth,0,ke,be,ue.data)}else{qe&&st&&t.texStorage2D(n.TEXTURE_2D,Oe,_e,Le[0].width,Le[0].height);for(let ee=0,C=Le.length;ee<C;ee++)ue=Le[ee],y.format!==on?ke!==null?qe?t.compressedTexSubImage2D(n.TEXTURE_2D,ee,0,0,ue.width,ue.height,ke,ue.data):t.compressedTexImage2D(n.TEXTURE_2D,ee,_e,ue.width,ue.height,0,ue.data):console.warn("THREE.WebGLRenderer: Attempt to load unsupported compressed texture format in .uploadTexture()"):qe?t.texSubImage2D(n.TEXTURE_2D,ee,0,0,ue.width,ue.height,ke,be,ue.data):t.texImage2D(n.TEXTURE_2D,ee,_e,ue.width,ue.height,0,ke,be,ue.data)}else if(y.isDataArrayTexture)qe?(st&&t.texStorage3D(n.TEXTURE_2D_ARRAY,Oe,_e,Y.width,Y.height,Y.depth),t.texSubImage3D(n.TEXTURE_2D_ARRAY,0,0,0,0,Y.width,Y.height,Y.depth,ke,be,Y.data)):t.texImage3D(n.TEXTURE_2D_ARRAY,0,_e,Y.width,Y.height,Y.depth,0,ke,be,Y.data);else if(y.isData3DTexture)qe?(st&&t.texStorage3D(n.TEXTURE_3D,Oe,_e,Y.width,Y.height,Y.depth),t.texSubImage3D(n.TEXTURE_3D,0,0,0,0,Y.width,Y.height,Y.depth,ke,be,Y.data)):t.texImage3D(n.TEXTURE_3D,0,_e,Y.width,Y.height,Y.depth,0,ke,be,Y.data);else if(y.isFramebufferTexture){if(st)if(qe)t.texStorage2D(n.TEXTURE_2D,Oe,_e,Y.width,Y.height);else{let ee=Y.width,C=Y.height;for(let ie=0;ie<Oe;ie++)t.texImage2D(n.TEXTURE_2D,ie,_e,ee,C,0,ke,be,null),ee>>=1,C>>=1}}else if(Le.length>0&&Xe){qe&&st&&t.texStorage2D(n.TEXTURE_2D,Oe,_e,Le[0].width,Le[0].height);for(let ee=0,C=Le.length;ee<C;ee++)ue=Le[ee],qe?t.texSubImage2D(n.TEXTURE_2D,ee,0,0,ke,be,ue):t.texImage2D(n.TEXTURE_2D,ee,_e,ke,be,ue);y.generateMipmaps=!1}else qe?(st&&t.texStorage2D(n.TEXTURE_2D,Oe,_e,Y.width,Y.height),t.texSubImage2D(n.TEXTURE_2D,0,0,0,ke,be,Y)):t.texImage2D(n.TEXTURE_2D,0,_e,ke,be,Y);E(y,Xe)&&x(K),de.__version=j.version,y.onUpdate&&y.onUpdate(y)}S.__version=y.version}function ge(S,y,D){if(y.image.length!==6)return;let K=X(S,y),J=y.source;t.bindTexture(n.TEXTURE_CUBE_MAP,S.__webglTexture,n.TEXTURE0+D);let j=i.get(J);if(J.version!==j.__version||K===!0){t.activeTexture(n.TEXTURE0+D);let de=Ye.getPrimaries(Ye.workingColorSpace),re=y.colorSpace===Kt?null:Ye.getPrimaries(y.colorSpace),he=y.colorSpace===Kt||de===re?n.NONE:n.BROWSER_DEFAULT_WEBGL;n.pixelStorei(n.UNPACK_FLIP_Y_WEBGL,y.flipY),n.pixelStorei(n.UNPACK_PREMULTIPLY_ALPHA_WEBGL,y.premultiplyAlpha),n.pixelStorei(n.UNPACK_ALIGNMENT,y.unpackAlignment),n.pixelStorei(n.UNPACK_COLORSPACE_CONVERSION_WEBGL,he);let Me=y.isCompressedTexture||y.image[0].isCompressedTexture,Ne=y.image[0]&&y.image[0].isDataTexture,Y=[];for(let ee=0;ee<6;ee++)!Me&&!Ne?Y[ee]=_(y.image[ee],!1,!0,s.maxCubemapSize):Y[ee]=Ne?y.image[ee].image:y.image[ee],Y[ee]=Ue(y,Y[ee]);let Xe=Y[0],ke=m(Xe)||a,be=r.convert(y.format,y.colorSpace),_e=r.convert(y.type),ue=b(y.internalFormat,be,_e,y.colorSpace),Le=a&&y.isVideoTexture!==!0,qe=j.__version===void 0||K===!0,st=P(y,Xe,ke);z(n.TEXTURE_CUBE_MAP,y,ke);let Oe;if(Me){Le&&qe&&t.texStorage2D(n.TEXTURE_CUBE_MAP,st,ue,Xe.width,Xe.height);for(let ee=0;ee<6;ee++){Oe=Y[ee].mipmaps;for(let C=0;C<Oe.length;C++){let ie=Oe[C];y.format!==on?be!==null?Le?t.compressedTexSubImage2D(n.TEXTURE_CUBE_MAP_POSITIVE_X+ee,C,0,0,ie.width,ie.height,be,ie.data):t.compressedTexImage2D(n.TEXTURE_CUBE_MAP_POSITIVE_X+ee,C,ue,ie.width,ie.height,0,ie.data):console.warn("THREE.WebGLRenderer: Attempt to load unsupported compressed texture format in .setTextureCube()"):Le?t.texSubImage2D(n.TEXTURE_CUBE_MAP_POSITIVE_X+ee,C,0,0,ie.width,ie.height,be,_e,ie.data):t.texImage2D(n.TEXTURE_CUBE_MAP_POSITIVE_X+ee,C,ue,ie.width,ie.height,0,be,_e,ie.data)}}}else{Oe=y.mipmaps,Le&&qe&&(Oe.length>0&&st++,t.texStorage2D(n.TEXTURE_CUBE_MAP,st,ue,Y[0].width,Y[0].height));for(let ee=0;ee<6;ee++)if(Ne){Le?t.texSubImage2D(n.TEXTURE_CUBE_MAP_POSITIVE_X+ee,0,0,0,Y[ee].width,Y[ee].height,be,_e,Y[ee].data):t.texImage2D(n.TEXTURE_CUBE_MAP_POSITIVE_X+ee,0,ue,Y[ee].width,Y[ee].height,0,be,_e,Y[ee].data);for(let C=0;C<Oe.length;C++){let se=Oe[C].image[ee].image;Le?t.texSubImage2D(n.TEXTURE_CUBE_MAP_POSITIVE_X+ee,C+1,0,0,se.width,se.height,be,_e,se.data):t.texImage2D(n.TEXTURE_CUBE_MAP_POSITIVE_X+ee,C+1,ue,se.width,se.height,0,be,_e,se.data)}}else{Le?t.texSubImage2D(n.TEXTURE_CUBE_MAP_POSITIVE_X+ee,0,0,0,be,_e,Y[ee]):t.texImage2D(n.TEXTURE_CUBE_MAP_POSITIVE_X+ee,0,ue,be,_e,Y[ee]);for(let C=0;C<Oe.length;C++){let ie=Oe[C];Le?t.texSubImage2D(n.TEXTURE_CUBE_MAP_POSITIVE_X+ee,C+1,0,0,be,_e,ie.image[ee]):t.texImage2D(n.TEXTURE_CUBE_MAP_POSITIVE_X+ee,C+1,ue,be,_e,ie.image[ee])}}}E(y,ke)&&x(n.TEXTURE_CUBE_MAP),j.__version=J.version,y.onUpdate&&y.onUpdate(y)}S.__version=y.version}function me(S,y,D,K,J,j){let de=r.convert(D.format,D.colorSpace),re=r.convert(D.type),he=b(D.internalFormat,de,re,D.colorSpace);if(!i.get(y).__hasExternalTextures){let Ne=Math.max(1,y.width>>j),Y=Math.max(1,y.height>>j);J===n.TEXTURE_3D||J===n.TEXTURE_2D_ARRAY?t.texImage3D(J,j,he,Ne,Y,y.depth,0,de,re,null):t.texImage2D(J,j,he,Ne,Y,0,de,re,null)}t.bindFramebuffer(n.FRAMEBUFFER,S),fe(y)?l.framebufferTexture2DMultisampleEXT(n.FRAMEBUFFER,K,J,i.get(D).__webglTexture,0,Te(y)):(J===n.TEXTURE_2D||J>=n.TEXTURE_CUBE_MAP_POSITIVE_X&&J<=n.TEXTURE_CUBE_MAP_NEGATIVE_Z)&&n.framebufferTexture2D(n.FRAMEBUFFER,K,J,i.get(D).__webglTexture,j),t.bindFramebuffer(n.FRAMEBUFFER,null)}function Ce(S,y,D){if(n.bindRenderbuffer(n.RENDERBUFFER,S),y.depthBuffer&&!y.stencilBuffer){let K=a===!0?n.DEPTH_COMPONENT24:n.DEPTH_COMPONENT16;if(D||fe(y)){let J=y.depthTexture;J&&J.isDepthTexture&&(J.type===ni?K=n.DEPTH_COMPONENT32F:J.type===ti&&(K=n.DEPTH_COMPONENT24));let j=Te(y);fe(y)?l.renderbufferStorageMultisampleEXT(n.RENDERBUFFER,j,K,y.width,y.height):n.renderbufferStorageMultisample(n.RENDERBUFFER,j,K,y.width,y.height)}else n.renderbufferStorage(n.RENDERBUFFER,K,y.width,y.height);n.framebufferRenderbuffer(n.FRAMEBUFFER,n.DEPTH_ATTACHMENT,n.RENDERBUFFER,S)}else if(y.depthBuffer&&y.stencilBuffer){let K=Te(y);D&&fe(y)===!1?n.renderbufferStorageMultisample(n.RENDERBUFFER,K,n.DEPTH24_STENCIL8,y.width,y.height):fe(y)?l.renderbufferStorageMultisampleEXT(n.RENDERBUFFER,K,n.DEPTH24_STENCIL8,y.width,y.height):n.renderbufferStorage(n.RENDERBUFFER,n.DEPTH_STENCIL,y.width,y.height),n.framebufferRenderbuffer(n.FRAMEBUFFER,n.DEPTH_STENCIL_ATTACHMENT,n.RENDERBUFFER,S)}else{let K=y.isWebGLMultipleRenderTargets===!0?y.texture:[y.texture];for(let J=0;J<K.length;J++){let j=K[J],de=r.convert(j.format,j.colorSpace),re=r.convert(j.type),he=b(j.internalFormat,de,re,j.colorSpace),Me=Te(y);D&&fe(y)===!1?n.renderbufferStorageMultisample(n.RENDERBUFFER,Me,he,y.width,y.height):fe(y)?l.renderbufferStorageMultisampleEXT(n.RENDERBUFFER,Me,he,y.width,y.height):n.renderbufferStorage(n.RENDERBUFFER,he,y.width,y.height)}}n.bindRenderbuffer(n.RENDERBUFFER,null)}function Pe(S,y){if(y&&y.isWebGLCubeRenderTarget)throw new Error("Depth Texture with cube render targets is not supported");if(t.bindFramebuffer(n.FRAMEBUFFER,S),!(y.depthTexture&&y.depthTexture.isDepthTexture))throw new Error("renderTarget.depthTexture must be an instance of THREE.DepthTexture");(!i.get(y.depthTexture).__webglTexture||y.depthTexture.image.width!==y.width||y.depthTexture.image.height!==y.height)&&(y.depthTexture.image.width=y.width,y.depthTexture.image.height=y.height,y.depthTexture.needsUpdate=!0),V(y.depthTexture,0);let K=i.get(y.depthTexture).__webglTexture,J=Te(y);if(y.depthTexture.format===Ui)fe(y)?l.framebufferTexture2DMultisampleEXT(n.FRAMEBUFFER,n.DEPTH_ATTACHMENT,n.TEXTURE_2D,K,0,J):n.framebufferTexture2D(n.FRAMEBUFFER,n.DEPTH_ATTACHMENT,n.TEXTURE_2D,K,0);else if(y.depthTexture.format===Ls)fe(y)?l.framebufferTexture2DMultisampleEXT(n.FRAMEBUFFER,n.DEPTH_STENCIL_ATTACHMENT,n.TEXTURE_2D,K,0,J):n.framebufferTexture2D(n.FRAMEBUFFER,n.DEPTH_STENCIL_ATTACHMENT,n.TEXTURE_2D,K,0);else throw new Error("Unknown depthTexture format")}function Se(S){let y=i.get(S),D=S.isWebGLCubeRenderTarget===!0;if(S.depthTexture&&!y.__autoAllocateDepthBuffer){if(D)throw new Error("target.depthTexture not supported in Cube render targets");Pe(y.__webglFramebuffer,S)}else if(D){y.__webglDepthbuffer=[];for(let K=0;K<6;K++)t.bindFramebuffer(n.FRAMEBUFFER,y.__webglFramebuffer[K]),y.__webglDepthbuffer[K]=n.createRenderbuffer(),Ce(y.__webglDepthbuffer[K],S,!1)}else t.bindFramebuffer(n.FRAMEBUFFER,y.__webglFramebuffer),y.__webglDepthbuffer=n.createRenderbuffer(),Ce(y.__webglDepthbuffer,S,!1);t.bindFramebuffer(n.FRAMEBUFFER,null)}function He(S,y,D){let K=i.get(S);y!==void 0&&me(K.__webglFramebuffer,S,S.texture,n.COLOR_ATTACHMENT0,n.TEXTURE_2D,0),D!==void 0&&Se(S)}function U(S){let y=S.texture,D=i.get(S),K=i.get(y);S.addEventListener("dispose",W),S.isWebGLMultipleRenderTargets!==!0&&(K.__webglTexture===void 0&&(K.__webglTexture=n.createTexture()),K.__version=y.version,o.memory.textures++);let J=S.isWebGLCubeRenderTarget===!0,j=S.isWebGLMultipleRenderTargets===!0,de=m(S)||a;if(J){D.__webglFramebuffer=[];for(let re=0;re<6;re++)if(a&&y.mipmaps&&y.mipmaps.length>0){D.__webglFramebuffer[re]=[];for(let he=0;he<y.mipmaps.length;he++)D.__webglFramebuffer[re][he]=n.createFramebuffer()}else D.__webglFramebuffer[re]=n.createFramebuffer()}else{if(a&&y.mipmaps&&y.mipmaps.length>0){D.__webglFramebuffer=[];for(let re=0;re<y.mipmaps.length;re++)D.__webglFramebuffer[re]=n.createFramebuffer()}else D.__webglFramebuffer=n.createFramebuffer();if(j)if(s.drawBuffers){let re=S.texture;for(let he=0,Me=re.length;he<Me;he++){let Ne=i.get(re[he]);Ne.__webglTexture===void 0&&(Ne.__webglTexture=n.createTexture(),o.memory.textures++)}}else console.warn("THREE.WebGLRenderer: WebGLMultipleRenderTargets can only be used with WebGL2 or WEBGL_draw_buffers extension.");if(a&&S.samples>0&&fe(S)===!1){let re=j?y:[y];D.__webglMultisampledFramebuffer=n.createFramebuffer(),D.__webglColorRenderbuffer=[],t.bindFramebuffer(n.FRAMEBUFFER,D.__webglMultisampledFramebuffer);for(let he=0;he<re.length;he++){let Me=re[he];D.__webglColorRenderbuffer[he]=n.createRenderbuffer(),n.bindRenderbuffer(n.RENDERBUFFER,D.__webglColorRenderbuffer[he]);let Ne=r.convert(Me.format,Me.colorSpace),Y=r.convert(Me.type),Xe=b(Me.internalFormat,Ne,Y,Me.colorSpace,S.isXRRenderTarget===!0),ke=Te(S);n.renderbufferStorageMultisample(n.RENDERBUFFER,ke,Xe,S.width,S.height),n.framebufferRenderbuffer(n.FRAMEBUFFER,n.COLOR_ATTACHMENT0+he,n.RENDERBUFFER,D.__webglColorRenderbuffer[he])}n.bindRenderbuffer(n.RENDERBUFFER,null),S.depthBuffer&&(D.__webglDepthRenderbuffer=n.createRenderbuffer(),Ce(D.__webglDepthRenderbuffer,S,!0)),t.bindFramebuffer(n.FRAMEBUFFER,null)}}if(J){t.bindTexture(n.TEXTURE_CUBE_MAP,K.__webglTexture),z(n.TEXTURE_CUBE_MAP,y,de);for(let re=0;re<6;re++)if(a&&y.mipmaps&&y.mipmaps.length>0)for(let he=0;he<y.mipmaps.length;he++)me(D.__webglFramebuffer[re][he],S,y,n.COLOR_ATTACHMENT0,n.TEXTURE_CUBE_MAP_POSITIVE_X+re,he);else me(D.__webglFramebuffer[re],S,y,n.COLOR_ATTACHMENT0,n.TEXTURE_CUBE_MAP_POSITIVE_X+re,0);E(y,de)&&x(n.TEXTURE_CUBE_MAP),t.unbindTexture()}else if(j){let re=S.texture;for(let he=0,Me=re.length;he<Me;he++){let Ne=re[he],Y=i.get(Ne);t.bindTexture(n.TEXTURE_2D,Y.__webglTexture),z(n.TEXTURE_2D,Ne,de),me(D.__webglFramebuffer,S,Ne,n.COLOR_ATTACHMENT0+he,n.TEXTURE_2D,0),E(Ne,de)&&x(n.TEXTURE_2D)}t.unbindTexture()}else{let re=n.TEXTURE_2D;if((S.isWebGL3DRenderTarget||S.isWebGLArrayRenderTarget)&&(a?re=S.isWebGL3DRenderTarget?n.TEXTURE_3D:n.TEXTURE_2D_ARRAY:console.error("THREE.WebGLTextures: THREE.Data3DTexture and THREE.DataArrayTexture only supported with WebGL2.")),t.bindTexture(re,K.__webglTexture),z(re,y,de),a&&y.mipmaps&&y.mipmaps.length>0)for(let he=0;he<y.mipmaps.length;he++)me(D.__webglFramebuffer[he],S,y,n.COLOR_ATTACHMENT0,re,he);else me(D.__webglFramebuffer,S,y,n.COLOR_ATTACHMENT0,re,0);E(y,de)&&x(re),t.unbindTexture()}S.depthBuffer&&Se(S)}function Tt(S){let y=m(S)||a,D=S.isWebGLMultipleRenderTargets===!0?S.texture:[S.texture];for(let K=0,J=D.length;K<J;K++){let j=D[K];if(E(j,y)){let de=S.isWebGLCubeRenderTarget?n.TEXTURE_CUBE_MAP:n.TEXTURE_2D,re=i.get(j).__webglTexture;t.bindTexture(de,re),x(de),t.unbindTexture()}}}function ye(S){if(a&&S.samples>0&&fe(S)===!1){let y=S.isWebGLMultipleRenderTargets?S.texture:[S.texture],D=S.width,K=S.height,J=n.COLOR_BUFFER_BIT,j=[],de=S.stencilBuffer?n.DEPTH_STENCIL_ATTACHMENT:n.DEPTH_ATTACHMENT,re=i.get(S),he=S.isWebGLMultipleRenderTargets===!0;if(he)for(let Me=0;Me<y.length;Me++)t.bindFramebuffer(n.FRAMEBUFFER,re.__webglMultisampledFramebuffer),n.framebufferRenderbuffer(n.FRAMEBUFFER,n.COLOR_ATTACHMENT0+Me,n.RENDERBUFFER,null),t.bindFramebuffer(n.FRAMEBUFFER,re.__webglFramebuffer),n.framebufferTexture2D(n.DRAW_FRAMEBUFFER,n.COLOR_ATTACHMENT0+Me,n.TEXTURE_2D,null,0);t.bindFramebuffer(n.READ_FRAMEBUFFER,re.__webglMultisampledFramebuffer),t.bindFramebuffer(n.DRAW_FRAMEBUFFER,re.__webglFramebuffer);for(let Me=0;Me<y.length;Me++){j.push(n.COLOR_ATTACHMENT0+Me),S.depthBuffer&&j.push(de);let Ne=re.__ignoreDepthValues!==void 0?re.__ignoreDepthValues:!1;if(Ne===!1&&(S.depthBuffer&&(J|=n.DEPTH_BUFFER_BIT),S.stencilBuffer&&(J|=n.STENCIL_BUFFER_BIT)),he&&n.framebufferRenderbuffer(n.READ_FRAMEBUFFER,n.COLOR_ATTACHMENT0,n.RENDERBUFFER,re.__webglColorRenderbuffer[Me]),Ne===!0&&(n.invalidateFramebuffer(n.READ_FRAMEBUFFER,[de]),n.invalidateFramebuffer(n.DRAW_FRAMEBUFFER,[de])),he){let Y=i.get(y[Me]).__webglTexture;n.framebufferTexture2D(n.DRAW_FRAMEBUFFER,n.COLOR_ATTACHMENT0,n.TEXTURE_2D,Y,0)}n.blitFramebuffer(0,0,D,K,0,0,D,K,J,n.NEAREST),c&&n.invalidateFramebuffer(n.READ_FRAMEBUFFER,j)}if(t.bindFramebuffer(n.READ_FRAMEBUFFER,null),t.bindFramebuffer(n.DRAW_FRAMEBUFFER,null),he)for(let Me=0;Me<y.length;Me++){t.bindFramebuffer(n.FRAMEBUFFER,re.__webglMultisampledFramebuffer),n.framebufferRenderbuffer(n.FRAMEBUFFER,n.COLOR_ATTACHMENT0+Me,n.RENDERBUFFER,re.__webglColorRenderbuffer[Me]);let Ne=i.get(y[Me]).__webglTexture;t.bindFramebuffer(n.FRAMEBUFFER,re.__webglFramebuffer),n.framebufferTexture2D(n.DRAW_FRAMEBUFFER,n.COLOR_ATTACHMENT0+Me,n.TEXTURE_2D,Ne,0)}t.bindFramebuffer(n.DRAW_FRAMEBUFFER,re.__webglMultisampledFramebuffer)}}function Te(S){return Math.min(s.maxSamples,S.samples)}function fe(S){let y=i.get(S);return a&&S.samples>0&&e.has("WEBGL_multisampled_render_to_texture")===!0&&y.__useRenderToTexture!==!1}function nt(S){let y=o.render.frame;h.get(S)!==y&&(h.set(S,y),S.update())}function Ue(S,y){let D=S.colorSpace,K=S.format,J=S.type;return S.isCompressedTexture===!0||S.isVideoTexture===!0||S.format===Mc||D!==On&&D!==Kt&&(Ye.getTransfer(D)===et?a===!1?e.has("EXT_sRGB")===!0&&K===on?(S.format=Mc,S.minFilter=$t,S.generateMipmaps=!1):y=Xo.sRGBToLinear(y):(K!==on||J!==ri)&&console.warn("THREE.WebGLTextures: sRGB encoded textures have to use RGBAFormat and UnsignedByteType."):console.error("THREE.WebGLTextures: Unsupported texture color space:",D)),y}this.allocateTextureUnit=L,this.resetTextureUnits=ne,this.setTexture2D=V,this.setTexture2DArray=q,this.setTexture3D=G,this.setTextureCube=H,this.rebindTextures=He,this.setupRenderTarget=U,this.updateRenderTargetMipmap=Tt,this.updateMultisampleRenderTarget=ye,this.setupDepthRenderbuffer=Se,this.setupFrameBufferTexture=me,this.useMultisampledRTT=fe}function mE(n,e,t){let i=t.isWebGL2;function s(r,o=Kt){let a,l=Ye.getTransfer(o);if(r===ri)return n.UNSIGNED_BYTE;if(r===xm)return n.UNSIGNED_SHORT_4_4_4_4;if(r===vm)return n.UNSIGNED_SHORT_5_5_5_1;if(r===av)return n.BYTE;if(r===lv)return n.SHORT;if(r===Qc)return n.UNSIGNED_SHORT;if(r===ym)return n.INT;if(r===ti)return n.UNSIGNED_INT;if(r===ni)return n.FLOAT;if(r===Mr)return i?n.HALF_FLOAT:(a=e.get("OES_texture_half_float"),a!==null?a.HALF_FLOAT_OES:null);if(r===cv)return n.ALPHA;if(r===on)return n.RGBA;if(r===hv)return n.LUMINANCE;if(r===uv)return n.LUMINANCE_ALPHA;if(r===Ui)return n.DEPTH_COMPONENT;if(r===Ls)return n.DEPTH_STENCIL;if(r===Mc)return a=e.get("EXT_sRGB"),a!==null?a.SRGB_ALPHA_EXT:null;if(r===fv)return n.RED;if(r===Mm)return n.RED_INTEGER;if(r===dv)return n.RG;if(r===Sm)return n.RG_INTEGER;if(r===wm)return n.RGBA_INTEGER;if(r===kl||r===zl||r===Vl||r===Hl)if(l===et)if(a=e.get("WEBGL_compressed_texture_s3tc_srgb"),a!==null){if(r===kl)return a.COMPRESSED_SRGB_S3TC_DXT1_EXT;if(r===zl)return a.COMPRESSED_SRGB_ALPHA_S3TC_DXT1_EXT;if(r===Vl)return a.COMPRESSED_SRGB_ALPHA_S3TC_DXT3_EXT;if(r===Hl)return a.COMPRESSED_SRGB_ALPHA_S3TC_DXT5_EXT}else return null;else if(a=e.get("WEBGL_compressed_texture_s3tc"),a!==null){if(r===kl)return a.COMPRESSED_RGB_S3TC_DXT1_EXT;if(r===zl)return a.COMPRESSED_RGBA_S3TC_DXT1_EXT;if(r===Vl)return a.COMPRESSED_RGBA_S3TC_DXT3_EXT;if(r===Hl)return a.COMPRESSED_RGBA_S3TC_DXT5_EXT}else return null;if(r===Qd||r===ep||r===tp||r===np)if(a=e.get("WEBGL_compressed_texture_pvrtc"),a!==null){if(r===Qd)return a.COMPRESSED_RGB_PVRTC_4BPPV1_IMG;if(r===ep)return a.COMPRESSED_RGB_PVRTC_2BPPV1_IMG;if(r===tp)return a.COMPRESSED_RGBA_PVRTC_4BPPV1_IMG;if(r===np)return a.COMPRESSED_RGBA_PVRTC_2BPPV1_IMG}else return null;if(r===Em)return a=e.get("WEBGL_compressed_texture_etc1"),a!==null?a.COMPRESSED_RGB_ETC1_WEBGL:null;if(r===ip||r===sp)if(a=e.get("WEBGL_compressed_texture_etc"),a!==null){if(r===ip)return l===et?a.COMPRESSED_SRGB8_ETC2:a.COMPRESSED_RGB8_ETC2;if(r===sp)return l===et?a.COMPRESSED_SRGB8_ALPHA8_ETC2_EAC:a.COMPRESSED_RGBA8_ETC2_EAC}else return null;if(r===rp||r===op||r===ap||r===lp||r===cp||r===hp||r===up||r===fp||r===dp||r===pp||r===mp||r===gp||r===_p||r===yp)if(a=e.get("WEBGL_compressed_texture_astc"),a!==null){if(r===rp)return l===et?a.COMPRESSED_SRGB8_ALPHA8_ASTC_4x4_KHR:a.COMPRESSED_RGBA_ASTC_4x4_KHR;if(r===op)return l===et?a.COMPRESSED_SRGB8_ALPHA8_ASTC_5x4_KHR:a.COMPRESSED_RGBA_ASTC_5x4_KHR;if(r===ap)return l===et?a.COMPRESSED_SRGB8_ALPHA8_ASTC_5x5_KHR:a.COMPRESSED_RGBA_ASTC_5x5_KHR;if(r===lp)return l===et?a.COMPRESSED_SRGB8_ALPHA8_ASTC_6x5_KHR:a.COMPRESSED_RGBA_ASTC_6x5_KHR;if(r===cp)return l===et?a.COMPRESSED_SRGB8_ALPHA8_ASTC_6x6_KHR:a.COMPRESSED_RGBA_ASTC_6x6_KHR;if(r===hp)return l===et?a.COMPRESSED_SRGB8_ALPHA8_ASTC_8x5_KHR:a.COMPRESSED_RGBA_ASTC_8x5_KHR;if(r===up)return l===et?a.COMPRESSED_SRGB8_ALPHA8_ASTC_8x6_KHR:a.COMPRESSED_RGBA_ASTC_8x6_KHR;if(r===fp)return l===et?a.COMPRESSED_SRGB8_ALPHA8_ASTC_8x8_KHR:a.COMPRESSED_RGBA_ASTC_8x8_KHR;if(r===dp)return l===et?a.COMPRESSED_SRGB8_ALPHA8_ASTC_10x5_KHR:a.COMPRESSED_RGBA_ASTC_10x5_KHR;if(r===pp)return l===et?a.COMPRESSED_SRGB8_ALPHA8_ASTC_10x6_KHR:a.COMPRESSED_RGBA_ASTC_10x6_KHR;if(r===mp)return l===et?a.COMPRESSED_SRGB8_ALPHA8_ASTC_10x8_KHR:a.COMPRESSED_RGBA_ASTC_10x8_KHR;if(r===gp)return l===et?a.COMPRESSED_SRGB8_ALPHA8_ASTC_10x10_KHR:a.COMPRESSED_RGBA_ASTC_10x10_KHR;if(r===_p)return l===et?a.COMPRESSED_SRGB8_ALPHA8_ASTC_12x10_KHR:a.COMPRESSED_RGBA_ASTC_12x10_KHR;if(r===yp)return l===et?a.COMPRESSED_SRGB8_ALPHA8_ASTC_12x12_KHR:a.COMPRESSED_RGBA_ASTC_12x12_KHR}else return null;if(r===Gl||r===xp||r===vp)if(a=e.get("EXT_texture_compression_bptc"),a!==null){if(r===Gl)return l===et?a.COMPRESSED_SRGB_ALPHA_BPTC_UNORM_EXT:a.COMPRESSED_RGBA_BPTC_UNORM_EXT;if(r===xp)return a.COMPRESSED_RGB_BPTC_SIGNED_FLOAT_EXT;if(r===vp)return a.COMPRESSED_RGB_BPTC_UNSIGNED_FLOAT_EXT}else return null;if(r===pv||r===Mp||r===Sp||r===wp)if(a=e.get("EXT_texture_compression_rgtc"),a!==null){if(r===Gl)return a.COMPRESSED_RED_RGTC1_EXT;if(r===Mp)return a.COMPRESSED_SIGNED_RED_RGTC1_EXT;if(r===Sp)return a.COMPRESSED_RED_GREEN_RGTC2_EXT;if(r===wp)return a.COMPRESSED_SIGNED_RED_GREEN_RGTC2_EXT}else return null;return r===Ii?i?n.UNSIGNED_INT_24_8:(a=e.get("WEBGL_depth_texture"),a!==null?a.UNSIGNED_INT_24_8_WEBGL:null):n[r]!==void 0?n[r]:null}return{convert:s}}var Fc=class extends Ht{constructor(e=[]){super(),this.isArrayCamera=!0,this.cameras=e}},bs=class extends _n{constructor(){super(),this.isGroup=!0,this.type="Group"}},gE={type:"move"},xr=class{constructor(){this._targetRay=null,this._grip=null,this._hand=null}getHandSpace(){return this._hand===null&&(this._hand=new bs,this._hand.matrixAutoUpdate=!1,this._hand.visible=!1,this._hand.joints={},this._hand.inputState={pinching:!1}),this._hand}getTargetRaySpace(){return this._targetRay===null&&(this._targetRay=new bs,this._targetRay.matrixAutoUpdate=!1,this._targetRay.visible=!1,this._targetRay.hasLinearVelocity=!1,this._targetRay.linearVelocity=new R,this._targetRay.hasAngularVelocity=!1,this._targetRay.angularVelocity=new R),this._targetRay}getGripSpace(){return this._grip===null&&(this._grip=new bs,this._grip.matrixAutoUpdate=!1,this._grip.visible=!1,this._grip.hasLinearVelocity=!1,this._grip.linearVelocity=new R,this._grip.hasAngularVelocity=!1,this._grip.angularVelocity=new R),this._grip}dispatchEvent(e){return this._targetRay!==null&&this._targetRay.dispatchEvent(e),this._grip!==null&&this._grip.dispatchEvent(e),this._hand!==null&&this._hand.dispatchEvent(e),this}connect(e){if(e&&e.hand){let t=this._hand;if(t)for(let i of e.hand.values())this._getHandJoint(t,i)}return this.dispatchEvent({type:"connected",data:e}),this}disconnect(e){return this.dispatchEvent({type:"disconnected",data:e}),this._targetRay!==null&&(this._targetRay.visible=!1),this._grip!==null&&(this._grip.visible=!1),this._hand!==null&&(this._hand.visible=!1),this}update(e,t,i){let s=null,r=null,o=null,a=this._targetRay,l=this._grip,c=this._hand;if(e&&t.session.visibilityState!=="visible-blurred"){if(c&&e.hand){o=!0;for(let _ of e.hand.values()){let m=t.getJointPose(_,i),p=this._getHandJoint(c,_);m!==null&&(p.matrix.fromArray(m.transform.matrix),p.matrix.decompose(p.position,p.rotation,p.scale),p.matrixWorldNeedsUpdate=!0,p.jointRadius=m.radius),p.visible=m!==null}let h=c.joints["index-finger-tip"],u=c.joints["thumb-tip"],f=h.position.distanceTo(u.position),d=.02,g=.005;c.inputState.pinching&&f>d+g?(c.inputState.pinching=!1,this.dispatchEvent({type:"pinchend",handedness:e.handedness,target:this})):!c.inputState.pinching&&f<=d-g&&(c.inputState.pinching=!0,this.dispatchEvent({type:"pinchstart",handedness:e.handedness,target:this}))}else l!==null&&e.gripSpace&&(r=t.getPose(e.gripSpace,i),r!==null&&(l.matrix.fromArray(r.transform.matrix),l.matrix.decompose(l.position,l.rotation,l.scale),l.matrixWorldNeedsUpdate=!0,r.linearVelocity?(l.hasLinearVelocity=!0,l.linearVelocity.copy(r.linearVelocity)):l.hasLinearVelocity=!1,r.angularVelocity?(l.hasAngularVelocity=!0,l.angularVelocity.copy(r.angularVelocity)):l.hasAngularVelocity=!1));a!==null&&(s=t.getPose(e.targetRaySpace,i),s===null&&r!==null&&(s=r),s!==null&&(a.matrix.fromArray(s.transform.matrix),a.matrix.decompose(a.position,a.rotation,a.scale),a.matrixWorldNeedsUpdate=!0,s.linearVelocity?(a.hasLinearVelocity=!0,a.linearVelocity.copy(s.linearVelocity)):a.hasLinearVelocity=!1,s.angularVelocity?(a.hasAngularVelocity=!0,a.angularVelocity.copy(s.angularVelocity)):a.hasAngularVelocity=!1,this.dispatchEvent(gE)))}return a!==null&&(a.visible=s!==null),l!==null&&(l.visible=r!==null),c!==null&&(c.visible=o!==null),this}_getHandJoint(e,t){if(e.joints[t.jointName]===void 0){let i=new bs;i.matrixAutoUpdate=!1,i.visible=!1,e.joints[t.jointName]=i,e.add(i)}return e.joints[t.jointName]}},kc=class extends ai{constructor(e,t){super();let i=this,s=null,r=1,o=null,a="local-floor",l=1,c=null,h=null,u=null,f=null,d=null,g=null,_=t.getContextAttributes(),m=null,p=null,E=[],x=[],b=new Ze,P=null,A=new Ht;A.layers.enable(1),A.viewport=new xt;let T=new Ht;T.layers.enable(2),T.viewport=new xt;let W=[A,T],M=new Fc;M.layers.enable(1),M.layers.enable(2);let w=null,k=null;this.cameraAutoUpdate=!0,this.enabled=!1,this.isPresenting=!1,this.getController=function(z){let X=E[z];return X===void 0&&(X=new xr,E[z]=X),X.getTargetRaySpace()},this.getControllerGrip=function(z){let X=E[z];return X===void 0&&(X=new xr,E[z]=X),X.getGripSpace()},this.getHand=function(z){let X=E[z];return X===void 0&&(X=new xr,E[z]=X),X.getHandSpace()};function Z(z){let X=x.indexOf(z.inputSource);if(X===-1)return;let ae=E[X];ae!==void 0&&(ae.update(z.inputSource,z.frame,c||o),ae.dispatchEvent({type:z.type,data:z.inputSource}))}function ne(){s.removeEventListener("select",Z),s.removeEventListener("selectstart",Z),s.removeEventListener("selectend",Z),s.removeEventListener("squeeze",Z),s.removeEventListener("squeezestart",Z),s.removeEventListener("squeezeend",Z),s.removeEventListener("end",ne),s.removeEventListener("inputsourceschange",L);for(let z=0;z<E.length;z++){let X=x[z];X!==null&&(x[z]=null,E[z].disconnect(X))}w=null,k=null,e.setRenderTarget(m),d=null,f=null,u=null,s=null,p=null,ce.stop(),i.isPresenting=!1,e.setPixelRatio(P),e.setSize(b.width,b.height,!1),i.dispatchEvent({type:"sessionend"})}this.setFramebufferScaleFactor=function(z){r=z,i.isPresenting===!0&&console.warn("THREE.WebXRManager: Cannot change framebuffer scale while presenting.")},this.setReferenceSpaceType=function(z){a=z,i.isPresenting===!0&&console.warn("THREE.WebXRManager: Cannot change reference space type while presenting.")},this.getReferenceSpace=function(){return c||o},this.setReferenceSpace=function(z){c=z},this.getBaseLayer=function(){return f!==null?f:d},this.getBinding=function(){return u},this.getFrame=function(){return g},this.getSession=function(){return s},this.setSession=async function(z){if(s=z,s!==null){if(m=e.getRenderTarget(),s.addEventListener("select",Z),s.addEventListener("selectstart",Z),s.addEventListener("selectend",Z),s.addEventListener("squeeze",Z),s.addEventListener("squeezestart",Z),s.addEventListener("squeezeend",Z),s.addEventListener("end",ne),s.addEventListener("inputsourceschange",L),_.xrCompatible!==!0&&await t.makeXRCompatible(),P=e.getPixelRatio(),e.getSize(b),s.renderState.layers===void 0||e.capabilities.isWebGL2===!1){let X={antialias:s.renderState.layers===void 0?_.antialias:!0,alpha:!0,depth:_.depth,stencil:_.stencil,framebufferScaleFactor:r};d=new XRWebGLLayer(s,t,X),s.updateRenderState({baseLayer:d}),e.setPixelRatio(1),e.setSize(d.framebufferWidth,d.framebufferHeight,!1),p=new Bn(d.framebufferWidth,d.framebufferHeight,{format:on,type:ri,colorSpace:e.outputColorSpace,stencilBuffer:_.stencil})}else{let X=null,ae=null,ge=null;_.depth&&(ge=_.stencil?t.DEPTH24_STENCIL8:t.DEPTH_COMPONENT24,X=_.stencil?Ls:Ui,ae=_.stencil?Ii:ti);let me={colorFormat:t.RGBA8,depthFormat:ge,scaleFactor:r};u=new XRWebGLBinding(s,t),f=u.createProjectionLayer(me),s.updateRenderState({layers:[f]}),e.setPixelRatio(1),e.setSize(f.textureWidth,f.textureHeight,!1),p=new Bn(f.textureWidth,f.textureHeight,{format:on,type:ri,depthTexture:new ia(f.textureWidth,f.textureHeight,ae,void 0,void 0,void 0,void 0,void 0,void 0,X),stencilBuffer:_.stencil,colorSpace:e.outputColorSpace,samples:_.antialias?4:0});let Ce=e.properties.get(p);Ce.__ignoreDepthValues=f.ignoreDepthValues}p.isXRRenderTarget=!0,this.setFoveation(l),c=null,o=await s.requestReferenceSpace(a),ce.setContext(s),ce.start(),i.isPresenting=!0,i.dispatchEvent({type:"sessionstart"})}},this.getEnvironmentBlendMode=function(){if(s!==null)return s.environmentBlendMode};function L(z){for(let X=0;X<z.removed.length;X++){let ae=z.removed[X],ge=x.indexOf(ae);ge>=0&&(x[ge]=null,E[ge].disconnect(ae))}for(let X=0;X<z.added.length;X++){let ae=z.added[X],ge=x.indexOf(ae);if(ge===-1){for(let Ce=0;Ce<E.length;Ce++)if(Ce>=x.length){x.push(ae),ge=Ce;break}else if(x[Ce]===null){x[Ce]=ae,ge=Ce;break}if(ge===-1)break}let me=E[ge];me&&me.connect(ae)}}let B=new R,V=new R;function q(z,X,ae){B.setFromMatrixPosition(X.matrixWorld),V.setFromMatrixPosition(ae.matrixWorld);let ge=B.distanceTo(V),me=X.projectionMatrix.elements,Ce=ae.projectionMatrix.elements,Pe=me[14]/(me[10]-1),Se=me[14]/(me[10]+1),He=(me[9]+1)/me[5],U=(me[9]-1)/me[5],Tt=(me[8]-1)/me[0],ye=(Ce[8]+1)/Ce[0],Te=Pe*Tt,fe=Pe*ye,nt=ge/(-Tt+ye),Ue=nt*-Tt;X.matrixWorld.decompose(z.position,z.quaternion,z.scale),z.translateX(Ue),z.translateZ(nt),z.matrixWorld.compose(z.position,z.quaternion,z.scale),z.matrixWorldInverse.copy(z.matrixWorld).invert();let S=Pe+nt,y=Se+nt,D=Te-Ue,K=fe+(ge-Ue),J=He*Se/y*S,j=U*Se/y*S;z.projectionMatrix.makePerspective(D,K,J,j,S,y),z.projectionMatrixInverse.copy(z.projectionMatrix).invert()}function G(z,X){X===null?z.matrixWorld.copy(z.matrix):z.matrixWorld.multiplyMatrices(X.matrixWorld,z.matrix),z.matrixWorldInverse.copy(z.matrixWorld).invert()}this.updateCamera=function(z){if(s===null)return;M.near=T.near=A.near=z.near,M.far=T.far=A.far=z.far,(w!==M.near||k!==M.far)&&(s.updateRenderState({depthNear:M.near,depthFar:M.far}),w=M.near,k=M.far);let X=z.parent,ae=M.cameras;G(M,X);for(let ge=0;ge<ae.length;ge++)G(ae[ge],X);ae.length===2?q(M,A,T):M.projectionMatrix.copy(A.projectionMatrix),H(z,M,X)};function H(z,X,ae){ae===null?z.matrix.copy(X.matrixWorld):(z.matrix.copy(ae.matrixWorld),z.matrix.invert(),z.matrix.multiply(X.matrixWorld)),z.matrix.decompose(z.position,z.quaternion,z.scale),z.updateMatrixWorld(!0),z.projectionMatrix.copy(X.projectionMatrix),z.projectionMatrixInverse.copy(X.projectionMatrixInverse),z.isPerspectiveCamera&&(z.fov=Sc*2*Math.atan(1/z.projectionMatrix.elements[5]),z.zoom=1)}this.getCamera=function(){return M},this.getFoveation=function(){if(!(f===null&&d===null))return l},this.setFoveation=function(z){l=z,f!==null&&(f.fixedFoveation=z),d!==null&&d.fixedFoveation!==void 0&&(d.fixedFoveation=z)};let $=null;function Q(z,X){if(h=X.getViewerPose(c||o),g=X,h!==null){let ae=h.views;d!==null&&(e.setRenderTargetFramebuffer(p,d.framebuffer),e.setRenderTarget(p));let ge=!1;ae.length!==M.cameras.length&&(M.cameras.length=0,ge=!0);for(let me=0;me<ae.length;me++){let Ce=ae[me],Pe=null;if(d!==null)Pe=d.getViewport(Ce);else{let He=u.getViewSubImage(f,Ce);Pe=He.viewport,me===0&&(e.setRenderTargetTextures(p,He.colorTexture,f.ignoreDepthValues?void 0:He.depthStencilTexture),e.setRenderTarget(p))}let Se=W[me];Se===void 0&&(Se=new Ht,Se.layers.enable(me),Se.viewport=new xt,W[me]=Se),Se.matrix.fromArray(Ce.transform.matrix),Se.matrix.decompose(Se.position,Se.quaternion,Se.scale),Se.projectionMatrix.fromArray(Ce.projectionMatrix),Se.projectionMatrixInverse.copy(Se.projectionMatrix).invert(),Se.viewport.set(Pe.x,Pe.y,Pe.width,Pe.height),me===0&&(M.matrix.copy(Se.matrix),M.matrix.decompose(M.position,M.quaternion,M.scale)),ge===!0&&M.cameras.push(Se)}}for(let ae=0;ae<E.length;ae++){let ge=x[ae],me=E[ae];ge!==null&&me!==void 0&&me.update(ge,X,c||o)}$&&$(z,X),X.detectedPlanes&&i.dispatchEvent({type:"planesdetected",data:X}),g=null}let ce=new Pm;ce.setAnimationLoop(Q),this.setAnimationLoop=function(z){$=z},this.dispose=function(){}}};function _E(n,e){function t(m,p){m.matrixAutoUpdate===!0&&m.updateMatrix(),p.value.copy(m.matrix)}function i(m,p){p.color.getRGB(m.fogColor.value,Rm(n)),p.isFog?(m.fogNear.value=p.near,m.fogFar.value=p.far):p.isFogExp2&&(m.fogDensity.value=p.density)}function s(m,p,E,x,b){p.isMeshBasicMaterial||p.isMeshLambertMaterial?r(m,p):p.isMeshToonMaterial?(r(m,p),u(m,p)):p.isMeshPhongMaterial?(r(m,p),h(m,p)):p.isMeshStandardMaterial?(r(m,p),f(m,p),p.isMeshPhysicalMaterial&&d(m,p,b)):p.isMeshMatcapMaterial?(r(m,p),g(m,p)):p.isMeshDepthMaterial?r(m,p):p.isMeshDistanceMaterial?(r(m,p),_(m,p)):p.isMeshNormalMaterial?r(m,p):p.isLineBasicMaterial?(o(m,p),p.isLineDashedMaterial&&a(m,p)):p.isPointsMaterial?l(m,p,E,x):p.isSpriteMaterial?c(m,p):p.isShadowMaterial?(m.color.value.copy(p.color),m.opacity.value=p.opacity):p.isShaderMaterial&&(p.uniformsNeedUpdate=!1)}function r(m,p){m.opacity.value=p.opacity,p.color&&m.diffuse.value.copy(p.color),p.emissive&&m.emissive.value.copy(p.emissive).multiplyScalar(p.emissiveIntensity),p.map&&(m.map.value=p.map,t(p.map,m.mapTransform)),p.alphaMap&&(m.alphaMap.value=p.alphaMap,t(p.alphaMap,m.alphaMapTransform)),p.bumpMap&&(m.bumpMap.value=p.bumpMap,t(p.bumpMap,m.bumpMapTransform),m.bumpScale.value=p.bumpScale,p.side===Bt&&(m.bumpScale.value*=-1)),p.normalMap&&(m.normalMap.value=p.normalMap,t(p.normalMap,m.normalMapTransform),m.normalScale.value.copy(p.normalScale),p.side===Bt&&m.normalScale.value.negate()),p.displacementMap&&(m.displacementMap.value=p.displacementMap,t(p.displacementMap,m.displacementMapTransform),m.displacementScale.value=p.displacementScale,m.displacementBias.value=p.displacementBias),p.emissiveMap&&(m.emissiveMap.value=p.emissiveMap,t(p.emissiveMap,m.emissiveMapTransform)),p.specularMap&&(m.specularMap.value=p.specularMap,t(p.specularMap,m.specularMapTransform)),p.alphaTest>0&&(m.alphaTest.value=p.alphaTest);let E=e.get(p).envMap;if(E&&(m.envMap.value=E,m.flipEnvMap.value=E.isCubeTexture&&E.isRenderTargetTexture===!1?-1:1,m.reflectivity.value=p.reflectivity,m.ior.value=p.ior,m.refractionRatio.value=p.refractionRatio),p.lightMap){m.lightMap.value=p.lightMap;let x=n._useLegacyLights===!0?Math.PI:1;m.lightMapIntensity.value=p.lightMapIntensity*x,t(p.lightMap,m.lightMapTransform)}p.aoMap&&(m.aoMap.value=p.aoMap,m.aoMapIntensity.value=p.aoMapIntensity,t(p.aoMap,m.aoMapTransform))}function o(m,p){m.diffuse.value.copy(p.color),m.opacity.value=p.opacity,p.map&&(m.map.value=p.map,t(p.map,m.mapTransform))}function a(m,p){m.dashSize.value=p.dashSize,m.totalSize.value=p.dashSize+p.gapSize,m.scale.value=p.scale}function l(m,p,E,x){m.diffuse.value.copy(p.color),m.opacity.value=p.opacity,m.size.value=p.size*E,m.scale.value=x*.5,p.map&&(m.map.value=p.map,t(p.map,m.uvTransform)),p.alphaMap&&(m.alphaMap.value=p.alphaMap,t(p.alphaMap,m.alphaMapTransform)),p.alphaTest>0&&(m.alphaTest.value=p.alphaTest)}function c(m,p){m.diffuse.value.copy(p.color),m.opacity.value=p.opacity,m.rotation.value=p.rotation,p.map&&(m.map.value=p.map,t(p.map,m.mapTransform)),p.alphaMap&&(m.alphaMap.value=p.alphaMap,t(p.alphaMap,m.alphaMapTransform)),p.alphaTest>0&&(m.alphaTest.value=p.alphaTest)}function h(m,p){m.specular.value.copy(p.specular),m.shininess.value=Math.max(p.shininess,1e-4)}function u(m,p){p.gradientMap&&(m.gradientMap.value=p.gradientMap)}function f(m,p){m.metalness.value=p.metalness,p.metalnessMap&&(m.metalnessMap.value=p.metalnessMap,t(p.metalnessMap,m.metalnessMapTransform)),m.roughness.value=p.roughness,p.roughnessMap&&(m.roughnessMap.value=p.roughnessMap,t(p.roughnessMap,m.roughnessMapTransform)),e.get(p).envMap&&(m.envMapIntensity.value=p.envMapIntensity)}function d(m,p,E){m.ior.value=p.ior,p.sheen>0&&(m.sheenColor.value.copy(p.sheenColor).multiplyScalar(p.sheen),m.sheenRoughness.value=p.sheenRoughness,p.sheenColorMap&&(m.sheenColorMap.value=p.sheenColorMap,t(p.sheenColorMap,m.sheenColorMapTransform)),p.sheenRoughnessMap&&(m.sheenRoughnessMap.value=p.sheenRoughnessMap,t(p.sheenRoughnessMap,m.sheenRoughnessMapTransform))),p.clearcoat>0&&(m.clearcoat.value=p.clearcoat,m.clearcoatRoughness.value=p.clearcoatRoughness,p.clearcoatMap&&(m.clearcoatMap.value=p.clearcoatMap,t(p.clearcoatMap,m.clearcoatMapTransform)),p.clearcoatRoughnessMap&&(m.clearcoatRoughnessMap.value=p.clearcoatRoughnessMap,t(p.clearcoatRoughnessMap,m.clearcoatRoughnessMapTransform)),p.clearcoatNormalMap&&(m.clearcoatNormalMap.value=p.clearcoatNormalMap,t(p.clearcoatNormalMap,m.clearcoatNormalMapTransform),m.clearcoatNormalScale.value.copy(p.clearcoatNormalScale),p.side===Bt&&m.clearcoatNormalScale.value.negate())),p.iridescence>0&&(m.iridescence.value=p.iridescence,m.iridescenceIOR.value=p.iridescenceIOR,m.iridescenceThicknessMinimum.value=p.iridescenceThicknessRange[0],m.iridescenceThicknessMaximum.value=p.iridescenceThicknessRange[1],p.iridescenceMap&&(m.iridescenceMap.value=p.iridescenceMap,t(p.iridescenceMap,m.iridescenceMapTransform)),p.iridescenceThicknessMap&&(m.iridescenceThicknessMap.value=p.iridescenceThicknessMap,t(p.iridescenceThicknessMap,m.iridescenceThicknessMapTransform))),p.transmission>0&&(m.transmission.value=p.transmission,m.transmissionSamplerMap.value=E.texture,m.transmissionSamplerSize.value.set(E.width,E.height),p.transmissionMap&&(m.transmissionMap.value=p.transmissionMap,t(p.transmissionMap,m.transmissionMapTransform)),m.thickness.value=p.thickness,p.thicknessMap&&(m.thicknessMap.value=p.thicknessMap,t(p.thicknessMap,m.thicknessMapTransform)),m.attenuationDistance.value=p.attenuationDistance,m.attenuationColor.value.copy(p.attenuationColor)),p.anisotropy>0&&(m.anisotropyVector.value.set(p.anisotropy*Math.cos(p.anisotropyRotation),p.anisotropy*Math.sin(p.anisotropyRotation)),p.anisotropyMap&&(m.anisotropyMap.value=p.anisotropyMap,t(p.anisotropyMap,m.anisotropyMapTransform))),m.specularIntensity.value=p.specularIntensity,m.specularColor.value.copy(p.specularColor),p.specularColorMap&&(m.specularColorMap.value=p.specularColorMap,t(p.specularColorMap,m.specularColorMapTransform)),p.specularIntensityMap&&(m.specularIntensityMap.value=p.specularIntensityMap,t(p.specularIntensityMap,m.specularIntensityMapTransform))}function g(m,p){p.matcap&&(m.matcap.value=p.matcap)}function _(m,p){let E=e.get(p).light;m.referencePosition.value.setFromMatrixPosition(E.matrixWorld),m.nearDistance.value=E.shadow.camera.near,m.farDistance.value=E.shadow.camera.far}return{refreshFogUniforms:i,refreshMaterialUniforms:s}}function yE(n,e,t,i){let s={},r={},o=[],a=t.isWebGL2?n.getParameter(n.MAX_UNIFORM_BUFFER_BINDINGS):0;function l(E,x){let b=x.program;i.uniformBlockBinding(E,b)}function c(E,x){let b=s[E.id];b===void 0&&(g(E),b=h(E),s[E.id]=b,E.addEventListener("dispose",m));let P=x.program;i.updateUBOMapping(E,P);let A=e.render.frame;r[E.id]!==A&&(f(E),r[E.id]=A)}function h(E){let x=u();E.__bindingPointIndex=x;let b=n.createBuffer(),P=E.__size,A=E.usage;return n.bindBuffer(n.UNIFORM_BUFFER,b),n.bufferData(n.UNIFORM_BUFFER,P,A),n.bindBuffer(n.UNIFORM_BUFFER,null),n.bindBufferBase(n.UNIFORM_BUFFER,x,b),b}function u(){for(let E=0;E<a;E++)if(o.indexOf(E)===-1)return o.push(E),E;return console.error("THREE.WebGLRenderer: Maximum number of simultaneously usable uniforms groups reached."),0}function f(E){let x=s[E.id],b=E.uniforms,P=E.__cache;n.bindBuffer(n.UNIFORM_BUFFER,x);for(let A=0,T=b.length;A<T;A++){let W=Array.isArray(b[A])?b[A]:[b[A]];for(let M=0,w=W.length;M<w;M++){let k=W[M];if(d(k,A,M,P)===!0){let Z=k.__offset,ne=Array.isArray(k.value)?k.value:[k.value],L=0;for(let B=0;B<ne.length;B++){let V=ne[B],q=_(V);typeof V=="number"||typeof V=="boolean"?(k.__data[0]=V,n.bufferSubData(n.UNIFORM_BUFFER,Z+L,k.__data)):V.isMatrix3?(k.__data[0]=V.elements[0],k.__data[1]=V.elements[1],k.__data[2]=V.elements[2],k.__data[3]=0,k.__data[4]=V.elements[3],k.__data[5]=V.elements[4],k.__data[6]=V.elements[5],k.__data[7]=0,k.__data[8]=V.elements[6],k.__data[9]=V.elements[7],k.__data[10]=V.elements[8],k.__data[11]=0):(V.toArray(k.__data,L),L+=q.storage/Float32Array.BYTES_PER_ELEMENT)}n.bufferSubData(n.UNIFORM_BUFFER,Z,k.__data)}}}n.bindBuffer(n.UNIFORM_BUFFER,null)}function d(E,x,b,P){let A=E.value,T=x+"_"+b;if(P[T]===void 0)return typeof A=="number"||typeof A=="boolean"?P[T]=A:P[T]=A.clone(),!0;{let W=P[T];if(typeof A=="number"||typeof A=="boolean"){if(W!==A)return P[T]=A,!0}else if(W.equals(A)===!1)return W.copy(A),!0}return!1}function g(E){let x=E.uniforms,b=0,P=16;for(let T=0,W=x.length;T<W;T++){let M=Array.isArray(x[T])?x[T]:[x[T]];for(let w=0,k=M.length;w<k;w++){let Z=M[w],ne=Array.isArray(Z.value)?Z.value:[Z.value];for(let L=0,B=ne.length;L<B;L++){let V=ne[L],q=_(V),G=b%P;G!==0&&P-G<q.boundary&&(b+=P-G),Z.__data=new Float32Array(q.storage/Float32Array.BYTES_PER_ELEMENT),Z.__offset=b,b+=q.storage}}}let A=b%P;return A>0&&(b+=P-A),E.__size=b,E.__cache={},this}function _(E){let x={boundary:0,storage:0};return typeof E=="number"||typeof E=="boolean"?(x.boundary=4,x.storage=4):E.isVector2?(x.boundary=8,x.storage=8):E.isVector3||E.isColor?(x.boundary=16,x.storage=12):E.isVector4?(x.boundary=16,x.storage=16):E.isMatrix3?(x.boundary=48,x.storage=48):E.isMatrix4?(x.boundary=64,x.storage=64):E.isTexture?console.warn("THREE.WebGLRenderer: Texture samplers can not be part of an uniforms group."):console.warn("THREE.WebGLRenderer: Unsupported uniform value type.",E),x}function m(E){let x=E.target;x.removeEventListener("dispose",m);let b=o.indexOf(x.__bindingPointIndex);o.splice(b,1),n.deleteBuffer(s[x.id]),delete s[x.id],delete r[x.id]}function p(){for(let E in s)n.deleteBuffer(s[E]);o=[],s={},r={}}return{bind:l,update:c,dispose:p}}var zc=class{constructor(e={}){let{canvas:t=Av(),context:i=null,depth:s=!0,stencil:r=!0,alpha:o=!1,antialias:a=!1,premultipliedAlpha:l=!0,preserveDrawingBuffer:c=!1,powerPreference:h="default",failIfMajorPerformanceCaveat:u=!1}=e;this.isWebGLRenderer=!0;let f;i!==null?f=i.getContextAttributes().alpha:f=o;let d=new Uint32Array(4),g=new Int32Array(4),_=null,m=null,p=[],E=[];this.domElement=t,this.debug={checkShaderErrors:!0,onShaderError:null},this.autoClear=!0,this.autoClearColor=!0,this.autoClearDepth=!0,this.autoClearStencil=!0,this.sortObjects=!0,this.clippingPlanes=[],this.localClippingEnabled=!1,this._outputColorSpace=yt,this._useLegacyLights=!1,this.toneMapping=si,this.toneMappingExposure=1;let x=this,b=!1,P=0,A=0,T=null,W=-1,M=null,w=new xt,k=new xt,Z=null,ne=new We(0),L=0,B=t.width,V=t.height,q=1,G=null,H=null,$=new xt(0,0,B,V),Q=new xt(0,0,B,V),ce=!1,z=new ta,X=!1,ae=!1,ge=null,me=new Et,Ce=new Ze,Pe=new R,Se={background:null,fog:null,environment:null,overrideMaterial:null,isScene:!0};function He(){return T===null?q:1}let U=i;function Tt(v,I){for(let O=0;O<v.length;O++){let F=v[O],N=t.getContext(F,I);if(N!==null)return N}return null}try{let v={alpha:!0,depth:s,stencil:r,antialias:a,premultipliedAlpha:l,preserveDrawingBuffer:c,powerPreference:h,failIfMajorPerformanceCaveat:u};if("setAttribute"in t&&t.setAttribute("data-engine",`three.js r${jc}`),t.addEventListener("webglcontextlost",ee,!1),t.addEventListener("webglcontextrestored",C,!1),t.addEventListener("webglcontextcreationerror",ie,!1),U===null){let I=["webgl2","webgl","experimental-webgl"];if(x.isWebGL1Renderer===!0&&I.shift(),U=Tt(I,v),U===null)throw Tt(I)?new Error("Error creating WebGL context with your selected attributes."):new Error("Error creating WebGL context.")}typeof WebGLRenderingContext<"u"&&U instanceof WebGLRenderingContext&&console.warn("THREE.WebGLRenderer: WebGL 1 support was deprecated in r153 and will be removed in r163."),U.getShaderPrecisionFormat===void 0&&(U.getShaderPrecisionFormat=function(){return{rangeMin:1,rangeMax:1,precision:1}})}catch(v){throw console.error("THREE.WebGLRenderer: "+v.message),v}let ye,Te,fe,nt,Ue,S,y,D,K,J,j,de,re,he,Me,Ne,Y,Xe,ke,be,_e,ue,Le,qe;function st(){ye=new BS(U),Te=new LS(U,ye,e),ye.init(Te),ue=new mE(U,ye,Te),fe=new dE(U,ye,Te),nt=new zS(U),Ue=new tE,S=new pE(U,ye,fe,Ue,Te,ue,nt),y=new US(x),D=new OS(x),K=new Zv(U,Te),Le=new RS(U,ye,K,Te),J=new FS(U,K,nt,Le),j=new WS(U,J,K,nt),ke=new GS(U,Te,S),Ne=new IS(Ue),de=new eE(x,y,D,ye,Te,Le,Ne),re=new _E(x,Ue),he=new iE,Me=new cE(ye,Te),Xe=new CS(x,y,D,fe,j,f,l),Y=new fE(x,j,Te),qe=new yE(U,nt,Te,fe),be=new PS(U,ye,nt,Te),_e=new kS(U,ye,nt,Te),nt.programs=de.programs,x.capabilities=Te,x.extensions=ye,x.properties=Ue,x.renderLists=he,x.shadowMap=Y,x.state=fe,x.info=nt}st();let Oe=new kc(x,U);this.xr=Oe,this.getContext=function(){return U},this.getContextAttributes=function(){return U.getContextAttributes()},this.forceContextLoss=function(){let v=ye.get("WEBGL_lose_context");v&&v.loseContext()},this.forceContextRestore=function(){let v=ye.get("WEBGL_lose_context");v&&v.restoreContext()},this.getPixelRatio=function(){return q},this.setPixelRatio=function(v){v!==void 0&&(q=v,this.setSize(B,V,!1))},this.getSize=function(v){return v.set(B,V)},this.setSize=function(v,I,O=!0){if(Oe.isPresenting){console.warn("THREE.WebGLRenderer: Can't change size while VR device is presenting.");return}B=v,V=I,t.width=Math.floor(v*q),t.height=Math.floor(I*q),O===!0&&(t.style.width=v+"px",t.style.height=I+"px"),this.setViewport(0,0,v,I)},this.getDrawingBufferSize=function(v){return v.set(B*q,V*q).floor()},this.setDrawingBufferSize=function(v,I,O){B=v,V=I,q=O,t.width=Math.floor(v*O),t.height=Math.floor(I*O),this.setViewport(0,0,v,I)},this.getCurrentViewport=function(v){return v.copy(w)},this.getViewport=function(v){return v.copy($)},this.setViewport=function(v,I,O,F){v.isVector4?$.set(v.x,v.y,v.z,v.w):$.set(v,I,O,F),fe.viewport(w.copy($).multiplyScalar(q).floor())},this.getScissor=function(v){return v.copy(Q)},this.setScissor=function(v,I,O,F){v.isVector4?Q.set(v.x,v.y,v.z,v.w):Q.set(v,I,O,F),fe.scissor(k.copy(Q).multiplyScalar(q).floor())},this.getScissorTest=function(){return ce},this.setScissorTest=function(v){fe.setScissorTest(ce=v)},this.setOpaqueSort=function(v){G=v},this.setTransparentSort=function(v){H=v},this.getClearColor=function(v){return v.copy(Xe.getClearColor())},this.setClearColor=function(){Xe.setClearColor.apply(Xe,arguments)},this.getClearAlpha=function(){return Xe.getClearAlpha()},this.setClearAlpha=function(){Xe.setClearAlpha.apply(Xe,arguments)},this.clear=function(v=!0,I=!0,O=!0){let F=0;if(v){let N=!1;if(T!==null){let le=T.texture.format;N=le===wm||le===Sm||le===Mm}if(N){let le=T.texture.type,pe=le===ri||le===ti||le===Qc||le===Ii||le===xm||le===vm,ve=Xe.getClearColor(),Ee=Xe.getClearAlpha(),De=ve.r,Ae=ve.g,Re=ve.b;pe?(d[0]=De,d[1]=Ae,d[2]=Re,d[3]=Ee,U.clearBufferuiv(U.COLOR,0,d)):(g[0]=De,g[1]=Ae,g[2]=Re,g[3]=Ee,U.clearBufferiv(U.COLOR,0,g))}else F|=U.COLOR_BUFFER_BIT}I&&(F|=U.DEPTH_BUFFER_BIT),O&&(F|=U.STENCIL_BUFFER_BIT,this.state.buffers.stencil.setMask(4294967295)),U.clear(F)},this.clearColor=function(){this.clear(!0,!1,!1)},this.clearDepth=function(){this.clear(!1,!0,!1)},this.clearStencil=function(){this.clear(!1,!1,!0)},this.dispose=function(){t.removeEventListener("webglcontextlost",ee,!1),t.removeEventListener("webglcontextrestored",C,!1),t.removeEventListener("webglcontextcreationerror",ie,!1),he.dispose(),Me.dispose(),Ue.dispose(),y.dispose(),D.dispose(),j.dispose(),Le.dispose(),qe.dispose(),de.dispose(),Oe.dispose(),Oe.removeEventListener("sessionstart",At),Oe.removeEventListener("sessionend",Ke),ge&&(ge.dispose(),ge=null),Ct.stop()};function ee(v){v.preventDefault(),console.log("THREE.WebGLRenderer: Context Lost."),b=!0}function C(){console.log("THREE.WebGLRenderer: Context Restored."),b=!1;let v=nt.autoReset,I=Y.enabled,O=Y.autoUpdate,F=Y.needsUpdate,N=Y.type;st(),nt.autoReset=v,Y.enabled=I,Y.autoUpdate=O,Y.needsUpdate=F,Y.type=N}function ie(v){console.error("THREE.WebGLRenderer: A WebGL context could not be created. Reason: ",v.statusMessage)}function se(v){let I=v.target;I.removeEventListener("dispose",se),we(I)}function we(v){xe(v),Ue.remove(v)}function xe(v){let I=Ue.get(v).programs;I!==void 0&&(I.forEach(function(O){de.releaseProgram(O)}),v.isShaderMaterial&&de.releaseShaderCache(v))}this.renderBufferDirect=function(v,I,O,F,N,le){I===null&&(I=Se);let pe=N.isMesh&&N.matrixWorld.determinant()<0,ve=Eg(v,I,O,F,N);fe.setMaterial(F,pe);let Ee=O.index,De=1;if(F.wireframe===!0){if(Ee=J.getWireframeAttribute(O),Ee===void 0)return;De=2}let Ae=O.drawRange,Re=O.attributes.position,at=Ae.start*De,kt=(Ae.start+Ae.count)*De;le!==null&&(at=Math.max(at,le.start*De),kt=Math.min(kt,(le.start+le.count)*De)),Ee!==null?(at=Math.max(at,0),kt=Math.min(kt,Ee.count)):Re!=null&&(at=Math.max(at,0),kt=Math.min(kt,Re.count));let pt=kt-at;if(pt<0||pt===1/0)return;Le.setup(N,F,ve,O,Ee);let xn,it=be;if(Ee!==null&&(xn=K.get(Ee),it=_e,it.setIndex(xn)),N.isMesh)F.wireframe===!0?(fe.setLineWidth(F.wireframeLinewidth*He()),it.setMode(U.LINES)):it.setMode(U.TRIANGLES);else if(N.isLine){let Be=F.linewidth;Be===void 0&&(Be=1),fe.setLineWidth(Be*He()),N.isLineSegments?it.setMode(U.LINES):N.isLineLoop?it.setMode(U.LINE_LOOP):it.setMode(U.LINE_STRIP)}else N.isPoints?it.setMode(U.POINTS):N.isSprite&&it.setMode(U.TRIANGLES);if(N.isBatchedMesh)it.renderMultiDraw(N._multiDrawStarts,N._multiDrawCounts,N._multiDrawCount);else if(N.isInstancedMesh)it.renderInstances(at,pt,N.count);else if(O.isInstancedBufferGeometry){let Be=O._maxInstanceCount!==void 0?O._maxInstanceCount:1/0,Sa=Math.min(O.instanceCount,Be);it.renderInstances(at,pt,Sa)}else it.render(at,pt)};function Je(v,I,O){v.transparent===!0&&v.side===Un&&v.forceSinglePass===!1?(v.side=Bt,v.needsUpdate=!0,Vr(v,I,O),v.side=oi,v.needsUpdate=!0,Vr(v,I,O),v.side=Un):Vr(v,I,O)}this.compile=function(v,I,O=null){O===null&&(O=v),m=Me.get(O),m.init(),E.push(m),O.traverseVisible(function(N){N.isLight&&N.layers.test(I.layers)&&(m.pushLight(N),N.castShadow&&m.pushShadow(N))}),v!==O&&v.traverseVisible(function(N){N.isLight&&N.layers.test(I.layers)&&(m.pushLight(N),N.castShadow&&m.pushShadow(N))}),m.setupLights(x._useLegacyLights);let F=new Set;return v.traverse(function(N){let le=N.material;if(le)if(Array.isArray(le))for(let pe=0;pe<le.length;pe++){let ve=le[pe];Je(ve,O,N),F.add(ve)}else Je(le,O,N),F.add(le)}),E.pop(),m=null,F},this.compileAsync=function(v,I,O=null){let F=this.compile(v,I,O);return new Promise(N=>{function le(){if(F.forEach(function(pe){Ue.get(pe).currentProgram.isReady()&&F.delete(pe)}),F.size===0){N(v);return}setTimeout(le,10)}ye.get("KHR_parallel_shader_compile")!==null?le():setTimeout(le,10)})};let $e=null;function dt(v){$e&&$e(v)}function At(){Ct.stop()}function Ke(){Ct.start()}let Ct=new Pm;Ct.setAnimationLoop(dt),typeof self<"u"&&Ct.setContext(self),this.setAnimationLoop=function(v){$e=v,Oe.setAnimationLoop(v),v===null?Ct.stop():Ct.start()},Oe.addEventListener("sessionstart",At),Oe.addEventListener("sessionend",Ke),this.render=function(v,I){if(I!==void 0&&I.isCamera!==!0){console.error("THREE.WebGLRenderer.render: camera is not an instance of THREE.Camera.");return}if(b===!0)return;v.matrixWorldAutoUpdate===!0&&v.updateMatrixWorld(),I.parent===null&&I.matrixWorldAutoUpdate===!0&&I.updateMatrixWorld(),Oe.enabled===!0&&Oe.isPresenting===!0&&(Oe.cameraAutoUpdate===!0&&Oe.updateCamera(I),I=Oe.getCamera()),v.isScene===!0&&v.onBeforeRender(x,v,I,T),m=Me.get(v,E.length),m.init(),E.push(m),me.multiplyMatrices(I.projectionMatrix,I.matrixWorldInverse),z.setFromProjectionMatrix(me),ae=this.localClippingEnabled,X=Ne.init(this.clippingPlanes,ae),_=he.get(v,p.length),_.init(),p.push(_),hn(v,I,0,x.sortObjects),_.finish(),x.sortObjects===!0&&_.sort(G,H),this.info.render.frame++,X===!0&&Ne.beginShadows();let O=m.state.shadowsArray;if(Y.render(O,v,I),X===!0&&Ne.endShadows(),this.info.autoReset===!0&&this.info.reset(),Xe.render(_,v),m.setupLights(x._useLegacyLights),I.isArrayCamera){let F=I.cameras;for(let N=0,le=F.length;N<le;N++){let pe=F[N];Th(_,v,pe,pe.viewport)}}else Th(_,v,I);T!==null&&(S.updateMultisampleRenderTarget(T),S.updateRenderTargetMipmap(T)),v.isScene===!0&&v.onAfterRender(x,v,I),Le.resetDefaultState(),W=-1,M=null,E.pop(),E.length>0?m=E[E.length-1]:m=null,p.pop(),p.length>0?_=p[p.length-1]:_=null};function hn(v,I,O,F){if(v.visible===!1)return;if(v.layers.test(I.layers)){if(v.isGroup)O=v.renderOrder;else if(v.isLOD)v.autoUpdate===!0&&v.update(I);else if(v.isLight)m.pushLight(v),v.castShadow&&m.pushShadow(v);else if(v.isSprite){if(!v.frustumCulled||z.intersectsSprite(v)){F&&Pe.setFromMatrixPosition(v.matrixWorld).applyMatrix4(me);let pe=j.update(v),ve=v.material;ve.visible&&_.push(v,pe,ve,O,Pe.z,null)}}else if((v.isMesh||v.isLine||v.isPoints)&&(!v.frustumCulled||z.intersectsObject(v))){let pe=j.update(v),ve=v.material;if(F&&(v.boundingSphere!==void 0?(v.boundingSphere===null&&v.computeBoundingSphere(),Pe.copy(v.boundingSphere.center)):(pe.boundingSphere===null&&pe.computeBoundingSphere(),Pe.copy(pe.boundingSphere.center)),Pe.applyMatrix4(v.matrixWorld).applyMatrix4(me)),Array.isArray(ve)){let Ee=pe.groups;for(let De=0,Ae=Ee.length;De<Ae;De++){let Re=Ee[De],at=ve[Re.materialIndex];at&&at.visible&&_.push(v,pe,at,O,Pe.z,Re)}}else ve.visible&&_.push(v,pe,ve,O,Pe.z,null)}}let le=v.children;for(let pe=0,ve=le.length;pe<ve;pe++)hn(le[pe],I,O,F)}function Th(v,I,O,F){let N=v.opaque,le=v.transmissive,pe=v.transparent;m.setupLightsView(O),X===!0&&Ne.setGlobalState(x.clippingPlanes,O),le.length>0&&wg(N,le,I,O),F&&fe.viewport(w.copy(F)),N.length>0&&zr(N,I,O),le.length>0&&zr(le,I,O),pe.length>0&&zr(pe,I,O),fe.buffers.depth.setTest(!0),fe.buffers.depth.setMask(!0),fe.buffers.color.setMask(!0),fe.setPolygonOffset(!1)}function wg(v,I,O,F){if((O.isScene===!0?O.overrideMaterial:null)!==null)return;let le=Te.isWebGL2;ge===null&&(ge=new Bn(1,1,{generateMipmaps:!0,type:ye.has("EXT_color_buffer_half_float")?Mr:ri,minFilter:vr,samples:le?4:0})),x.getDrawingBufferSize(Ce),le?ge.setSize(Ce.x,Ce.y):ge.setSize(wc(Ce.x),wc(Ce.y));let pe=x.getRenderTarget();x.setRenderTarget(ge),x.getClearColor(ne),L=x.getClearAlpha(),L<1&&x.setClearColor(16777215,.5),x.clear();let ve=x.toneMapping;x.toneMapping=si,zr(v,O,F),S.updateMultisampleRenderTarget(ge),S.updateRenderTargetMipmap(ge);let Ee=!1;for(let De=0,Ae=I.length;De<Ae;De++){let Re=I[De],at=Re.object,kt=Re.geometry,pt=Re.material,xn=Re.group;if(pt.side===Un&&at.layers.test(F.layers)){let it=pt.side;pt.side=Bt,pt.needsUpdate=!0,Ah(at,O,F,kt,pt,xn),pt.side=it,pt.needsUpdate=!0,Ee=!0}}Ee===!0&&(S.updateMultisampleRenderTarget(ge),S.updateRenderTargetMipmap(ge)),x.setRenderTarget(pe),x.setClearColor(ne,L),x.toneMapping=ve}function zr(v,I,O){let F=I.isScene===!0?I.overrideMaterial:null;for(let N=0,le=v.length;N<le;N++){let pe=v[N],ve=pe.object,Ee=pe.geometry,De=F===null?pe.material:F,Ae=pe.group;ve.layers.test(O.layers)&&Ah(ve,I,O,Ee,De,Ae)}}function Ah(v,I,O,F,N,le){v.onBeforeRender(x,I,O,F,N,le),v.modelViewMatrix.multiplyMatrices(O.matrixWorldInverse,v.matrixWorld),v.normalMatrix.getNormalMatrix(v.modelViewMatrix),N.onBeforeRender(x,I,O,F,v,le),N.transparent===!0&&N.side===Un&&N.forceSinglePass===!1?(N.side=Bt,N.needsUpdate=!0,x.renderBufferDirect(O,I,F,N,v,le),N.side=oi,N.needsUpdate=!0,x.renderBufferDirect(O,I,F,N,v,le),N.side=Un):x.renderBufferDirect(O,I,F,N,v,le),v.onAfterRender(x,I,O,F,N,le)}function Vr(v,I,O){I.isScene!==!0&&(I=Se);let F=Ue.get(v),N=m.state.lights,le=m.state.shadowsArray,pe=N.state.version,ve=de.getParameters(v,N.state,le,I,O),Ee=de.getProgramCacheKey(ve),De=F.programs;F.environment=v.isMeshStandardMaterial?I.environment:null,F.fog=I.fog,F.envMap=(v.isMeshStandardMaterial?D:y).get(v.envMap||F.environment),De===void 0&&(v.addEventListener("dispose",se),De=new Map,F.programs=De);let Ae=De.get(Ee);if(Ae!==void 0){if(F.currentProgram===Ae&&F.lightsStateVersion===pe)return Rh(v,ve),Ae}else ve.uniforms=de.getUniforms(v),v.onBuild(O,ve,x),v.onBeforeCompile(ve,x),Ae=de.acquireProgram(ve,Ee),De.set(Ee,Ae),F.uniforms=ve.uniforms;let Re=F.uniforms;return(!v.isShaderMaterial&&!v.isRawShaderMaterial||v.clipping===!0)&&(Re.clippingPlanes=Ne.uniform),Rh(v,ve),F.needsLights=Tg(v),F.lightsStateVersion=pe,F.needsLights&&(Re.ambientLightColor.value=N.state.ambient,Re.lightProbe.value=N.state.probe,Re.directionalLights.value=N.state.directional,Re.directionalLightShadows.value=N.state.directionalShadow,Re.spotLights.value=N.state.spot,Re.spotLightShadows.value=N.state.spotShadow,Re.rectAreaLights.value=N.state.rectArea,Re.ltc_1.value=N.state.rectAreaLTC1,Re.ltc_2.value=N.state.rectAreaLTC2,Re.pointLights.value=N.state.point,Re.pointLightShadows.value=N.state.pointShadow,Re.hemisphereLights.value=N.state.hemi,Re.directionalShadowMap.value=N.state.directionalShadowMap,Re.directionalShadowMatrix.value=N.state.directionalShadowMatrix,Re.spotShadowMap.value=N.state.spotShadowMap,Re.spotLightMatrix.value=N.state.spotLightMatrix,Re.spotLightMap.value=N.state.spotLightMap,Re.pointShadowMap.value=N.state.pointShadowMap,Re.pointShadowMatrix.value=N.state.pointShadowMatrix),F.currentProgram=Ae,F.uniformsList=null,Ae}function Ch(v){if(v.uniformsList===null){let I=v.currentProgram.getUniforms();v.uniformsList=Cs.seqWithValue(I.seq,v.uniforms)}return v.uniformsList}function Rh(v,I){let O=Ue.get(v);O.outputColorSpace=I.outputColorSpace,O.batching=I.batching,O.instancing=I.instancing,O.instancingColor=I.instancingColor,O.skinning=I.skinning,O.morphTargets=I.morphTargets,O.morphNormals=I.morphNormals,O.morphColors=I.morphColors,O.morphTargetsCount=I.morphTargetsCount,O.numClippingPlanes=I.numClippingPlanes,O.numIntersection=I.numClipIntersection,O.vertexAlphas=I.vertexAlphas,O.vertexTangents=I.vertexTangents,O.toneMapping=I.toneMapping}function Eg(v,I,O,F,N){I.isScene!==!0&&(I=Se),S.resetTextureUnits();let le=I.fog,pe=F.isMeshStandardMaterial?I.environment:null,ve=T===null?x.outputColorSpace:T.isXRRenderTarget===!0?T.texture.colorSpace:On,Ee=(F.isMeshStandardMaterial?D:y).get(F.envMap||pe),De=F.vertexColors===!0&&!!O.attributes.color&&O.attributes.color.itemSize===4,Ae=!!O.attributes.tangent&&(!!F.normalMap||F.anisotropy>0),Re=!!O.morphAttributes.position,at=!!O.morphAttributes.normal,kt=!!O.morphAttributes.color,pt=si;F.toneMapped&&(T===null||T.isXRRenderTarget===!0)&&(pt=x.toneMapping);let xn=O.morphAttributes.position||O.morphAttributes.normal||O.morphAttributes.color,it=xn!==void 0?xn.length:0,Be=Ue.get(F),Sa=m.state.lights;if(X===!0&&(ae===!0||v!==M)){let Wt=v===M&&F.id===W;Ne.setState(F,v,Wt)}let rt=!1;F.version===Be.__version?(Be.needsLights&&Be.lightsStateVersion!==Sa.state.version||Be.outputColorSpace!==ve||N.isBatchedMesh&&Be.batching===!1||!N.isBatchedMesh&&Be.batching===!0||N.isInstancedMesh&&Be.instancing===!1||!N.isInstancedMesh&&Be.instancing===!0||N.isSkinnedMesh&&Be.skinning===!1||!N.isSkinnedMesh&&Be.skinning===!0||N.isInstancedMesh&&Be.instancingColor===!0&&N.instanceColor===null||N.isInstancedMesh&&Be.instancingColor===!1&&N.instanceColor!==null||Be.envMap!==Ee||F.fog===!0&&Be.fog!==le||Be.numClippingPlanes!==void 0&&(Be.numClippingPlanes!==Ne.numPlanes||Be.numIntersection!==Ne.numIntersection)||Be.vertexAlphas!==De||Be.vertexTangents!==Ae||Be.morphTargets!==Re||Be.morphNormals!==at||Be.morphColors!==kt||Be.toneMapping!==pt||Te.isWebGL2===!0&&Be.morphTargetsCount!==it)&&(rt=!0):(rt=!0,Be.__version=F.version);let fi=Be.currentProgram;rt===!0&&(fi=Vr(F,I,N));let Ph=!1,Hs=!1,wa=!1,vt=fi.getUniforms(),di=Be.uniforms;if(fe.useProgram(fi.program)&&(Ph=!0,Hs=!0,wa=!0),F.id!==W&&(W=F.id,Hs=!0),Ph||M!==v){vt.setValue(U,"projectionMatrix",v.projectionMatrix),vt.setValue(U,"viewMatrix",v.matrixWorldInverse);let Wt=vt.map.cameraPosition;Wt!==void 0&&Wt.setValue(U,Pe.setFromMatrixPosition(v.matrixWorld)),Te.logarithmicDepthBuffer&&vt.setValue(U,"logDepthBufFC",2/(Math.log(v.far+1)/Math.LN2)),(F.isMeshPhongMaterial||F.isMeshToonMaterial||F.isMeshLambertMaterial||F.isMeshBasicMaterial||F.isMeshStandardMaterial||F.isShaderMaterial)&&vt.setValue(U,"isOrthographic",v.isOrthographicCamera===!0),M!==v&&(M=v,Hs=!0,wa=!0)}if(N.isSkinnedMesh){vt.setOptional(U,N,"bindMatrix"),vt.setOptional(U,N,"bindMatrixInverse");let Wt=N.skeleton;Wt&&(Te.floatVertexTextures?(Wt.boneTexture===null&&Wt.computeBoneTexture(),vt.setValue(U,"boneTexture",Wt.boneTexture,S)):console.warn("THREE.WebGLRenderer: SkinnedMesh can only be used with WebGL 2. With WebGL 1 OES_texture_float and vertex textures support is required."))}N.isBatchedMesh&&(vt.setOptional(U,N,"batchingTexture"),vt.setValue(U,"batchingTexture",N._matricesTexture,S));let Ea=O.morphAttributes;if((Ea.position!==void 0||Ea.normal!==void 0||Ea.color!==void 0&&Te.isWebGL2===!0)&&ke.update(N,O,fi),(Hs||Be.receiveShadow!==N.receiveShadow)&&(Be.receiveShadow=N.receiveShadow,vt.setValue(U,"receiveShadow",N.receiveShadow)),F.isMeshGouraudMaterial&&F.envMap!==null&&(di.envMap.value=Ee,di.flipEnvMap.value=Ee.isCubeTexture&&Ee.isRenderTargetTexture===!1?-1:1),Hs&&(vt.setValue(U,"toneMappingExposure",x.toneMappingExposure),Be.needsLights&&bg(di,wa),le&&F.fog===!0&&re.refreshFogUniforms(di,le),re.refreshMaterialUniforms(di,F,q,V,ge),Cs.upload(U,Ch(Be),di,S)),F.isShaderMaterial&&F.uniformsNeedUpdate===!0&&(Cs.upload(U,Ch(Be),di,S),F.uniformsNeedUpdate=!1),F.isSpriteMaterial&&vt.setValue(U,"center",N.center),vt.setValue(U,"modelViewMatrix",N.modelViewMatrix),vt.setValue(U,"normalMatrix",N.normalMatrix),vt.setValue(U,"modelMatrix",N.matrixWorld),F.isShaderMaterial||F.isRawShaderMaterial){let Wt=F.uniformsGroups;for(let ba=0,Ag=Wt.length;ba<Ag;ba++)if(Te.isWebGL2){let Lh=Wt[ba];qe.update(Lh,fi),qe.bind(Lh,fi)}else console.warn("THREE.WebGLRenderer: Uniform Buffer Objects can only be used with WebGL 2.")}return fi}function bg(v,I){v.ambientLightColor.needsUpdate=I,v.lightProbe.needsUpdate=I,v.directionalLights.needsUpdate=I,v.directionalLightShadows.needsUpdate=I,v.pointLights.needsUpdate=I,v.pointLightShadows.needsUpdate=I,v.spotLights.needsUpdate=I,v.spotLightShadows.needsUpdate=I,v.rectAreaLights.needsUpdate=I,v.hemisphereLights.needsUpdate=I}function Tg(v){return v.isMeshLambertMaterial||v.isMeshToonMaterial||v.isMeshPhongMaterial||v.isMeshStandardMaterial||v.isShadowMaterial||v.isShaderMaterial&&v.lights===!0}this.getActiveCubeFace=function(){return P},this.getActiveMipmapLevel=function(){return A},this.getRenderTarget=function(){return T},this.setRenderTargetTextures=function(v,I,O){Ue.get(v.texture).__webglTexture=I,Ue.get(v.depthTexture).__webglTexture=O;let F=Ue.get(v);F.__hasExternalTextures=!0,F.__hasExternalTextures&&(F.__autoAllocateDepthBuffer=O===void 0,F.__autoAllocateDepthBuffer||ye.has("WEBGL_multisampled_render_to_texture")===!0&&(console.warn("THREE.WebGLRenderer: Render-to-texture extension was disabled because an external texture was provided"),F.__useRenderToTexture=!1))},this.setRenderTargetFramebuffer=function(v,I){let O=Ue.get(v);O.__webglFramebuffer=I,O.__useDefaultFramebuffer=I===void 0},this.setRenderTarget=function(v,I=0,O=0){T=v,P=I,A=O;let F=!0,N=null,le=!1,pe=!1;if(v){let Ee=Ue.get(v);Ee.__useDefaultFramebuffer!==void 0?(fe.bindFramebuffer(U.FRAMEBUFFER,null),F=!1):Ee.__webglFramebuffer===void 0?S.setupRenderTarget(v):Ee.__hasExternalTextures&&S.rebindTextures(v,Ue.get(v.texture).__webglTexture,Ue.get(v.depthTexture).__webglTexture);let De=v.texture;(De.isData3DTexture||De.isDataArrayTexture||De.isCompressedArrayTexture)&&(pe=!0);let Ae=Ue.get(v).__webglFramebuffer;v.isWebGLCubeRenderTarget?(Array.isArray(Ae[I])?N=Ae[I][O]:N=Ae[I],le=!0):Te.isWebGL2&&v.samples>0&&S.useMultisampledRTT(v)===!1?N=Ue.get(v).__webglMultisampledFramebuffer:Array.isArray(Ae)?N=Ae[O]:N=Ae,w.copy(v.viewport),k.copy(v.scissor),Z=v.scissorTest}else w.copy($).multiplyScalar(q).floor(),k.copy(Q).multiplyScalar(q).floor(),Z=ce;if(fe.bindFramebuffer(U.FRAMEBUFFER,N)&&Te.drawBuffers&&F&&fe.drawBuffers(v,N),fe.viewport(w),fe.scissor(k),fe.setScissorTest(Z),le){let Ee=Ue.get(v.texture);U.framebufferTexture2D(U.FRAMEBUFFER,U.COLOR_ATTACHMENT0,U.TEXTURE_CUBE_MAP_POSITIVE_X+I,Ee.__webglTexture,O)}else if(pe){let Ee=Ue.get(v.texture),De=I||0;U.framebufferTextureLayer(U.FRAMEBUFFER,U.COLOR_ATTACHMENT0,Ee.__webglTexture,O||0,De)}W=-1},this.readRenderTargetPixels=function(v,I,O,F,N,le,pe){if(!(v&&v.isWebGLRenderTarget)){console.error("THREE.WebGLRenderer.readRenderTargetPixels: renderTarget is not THREE.WebGLRenderTarget.");return}let ve=Ue.get(v).__webglFramebuffer;if(v.isWebGLCubeRenderTarget&&pe!==void 0&&(ve=ve[pe]),ve){fe.bindFramebuffer(U.FRAMEBUFFER,ve);try{let Ee=v.texture,De=Ee.format,Ae=Ee.type;if(De!==on&&ue.convert(De)!==U.getParameter(U.IMPLEMENTATION_COLOR_READ_FORMAT)){console.error("THREE.WebGLRenderer.readRenderTargetPixels: renderTarget is not in RGBA or implementation defined format.");return}let Re=Ae===Mr&&(ye.has("EXT_color_buffer_half_float")||Te.isWebGL2&&ye.has("EXT_color_buffer_float"));if(Ae!==ri&&ue.convert(Ae)!==U.getParameter(U.IMPLEMENTATION_COLOR_READ_TYPE)&&!(Ae===ni&&(Te.isWebGL2||ye.has("OES_texture_float")||ye.has("WEBGL_color_buffer_float")))&&!Re){console.error("THREE.WebGLRenderer.readRenderTargetPixels: renderTarget is not in UnsignedByteType or implementation defined type.");return}I>=0&&I<=v.width-F&&O>=0&&O<=v.height-N&&U.readPixels(I,O,F,N,ue.convert(De),ue.convert(Ae),le)}finally{let Ee=T!==null?Ue.get(T).__webglFramebuffer:null;fe.bindFramebuffer(U.FRAMEBUFFER,Ee)}}},this.copyFramebufferToTexture=function(v,I,O=0){let F=Math.pow(2,-O),N=Math.floor(I.image.width*F),le=Math.floor(I.image.height*F);S.setTexture2D(I,0),U.copyTexSubImage2D(U.TEXTURE_2D,O,0,0,v.x,v.y,N,le),fe.unbindTexture()},this.copyTextureToTexture=function(v,I,O,F=0){let N=I.image.width,le=I.image.height,pe=ue.convert(O.format),ve=ue.convert(O.type);S.setTexture2D(O,0),U.pixelStorei(U.UNPACK_FLIP_Y_WEBGL,O.flipY),U.pixelStorei(U.UNPACK_PREMULTIPLY_ALPHA_WEBGL,O.premultiplyAlpha),U.pixelStorei(U.UNPACK_ALIGNMENT,O.unpackAlignment),I.isDataTexture?U.texSubImage2D(U.TEXTURE_2D,F,v.x,v.y,N,le,pe,ve,I.image.data):I.isCompressedTexture?U.compressedTexSubImage2D(U.TEXTURE_2D,F,v.x,v.y,I.mipmaps[0].width,I.mipmaps[0].height,pe,I.mipmaps[0].data):U.texSubImage2D(U.TEXTURE_2D,F,v.x,v.y,pe,ve,I.image),F===0&&O.generateMipmaps&&U.generateMipmap(U.TEXTURE_2D),fe.unbindTexture()},this.copyTextureToTexture3D=function(v,I,O,F,N=0){if(x.isWebGL1Renderer){console.warn("THREE.WebGLRenderer.copyTextureToTexture3D: can only be used with WebGL2.");return}let le=v.max.x-v.min.x+1,pe=v.max.y-v.min.y+1,ve=v.max.z-v.min.z+1,Ee=ue.convert(F.format),De=ue.convert(F.type),Ae;if(F.isData3DTexture)S.setTexture3D(F,0),Ae=U.TEXTURE_3D;else if(F.isDataArrayTexture||F.isCompressedArrayTexture)S.setTexture2DArray(F,0),Ae=U.TEXTURE_2D_ARRAY;else{console.warn("THREE.WebGLRenderer.copyTextureToTexture3D: only supports THREE.DataTexture3D and THREE.DataTexture2DArray.");return}U.pixelStorei(U.UNPACK_FLIP_Y_WEBGL,F.flipY),U.pixelStorei(U.UNPACK_PREMULTIPLY_ALPHA_WEBGL,F.premultiplyAlpha),U.pixelStorei(U.UNPACK_ALIGNMENT,F.unpackAlignment);let Re=U.getParameter(U.UNPACK_ROW_LENGTH),at=U.getParameter(U.UNPACK_IMAGE_HEIGHT),kt=U.getParameter(U.UNPACK_SKIP_PIXELS),pt=U.getParameter(U.UNPACK_SKIP_ROWS),xn=U.getParameter(U.UNPACK_SKIP_IMAGES),it=O.isCompressedTexture?O.mipmaps[N]:O.image;U.pixelStorei(U.UNPACK_ROW_LENGTH,it.width),U.pixelStorei(U.UNPACK_IMAGE_HEIGHT,it.height),U.pixelStorei(U.UNPACK_SKIP_PIXELS,v.min.x),U.pixelStorei(U.UNPACK_SKIP_ROWS,v.min.y),U.pixelStorei(U.UNPACK_SKIP_IMAGES,v.min.z),O.isDataTexture||O.isData3DTexture?U.texSubImage3D(Ae,N,I.x,I.y,I.z,le,pe,ve,Ee,De,it.data):O.isCompressedArrayTexture?(console.warn("THREE.WebGLRenderer.copyTextureToTexture3D: untested support for compressed srcTexture."),U.compressedTexSubImage3D(Ae,N,I.x,I.y,I.z,le,pe,ve,Ee,it.data)):U.texSubImage3D(Ae,N,I.x,I.y,I.z,le,pe,ve,Ee,De,it),U.pixelStorei(U.UNPACK_ROW_LENGTH,Re),U.pixelStorei(U.UNPACK_IMAGE_HEIGHT,at),U.pixelStorei(U.UNPACK_SKIP_PIXELS,kt),U.pixelStorei(U.UNPACK_SKIP_ROWS,pt),U.pixelStorei(U.UNPACK_SKIP_IMAGES,xn),N===0&&F.generateMipmaps&&U.generateMipmap(Ae),fe.unbindTexture()},this.initTexture=function(v){v.isCubeTexture?S.setTextureCube(v,0):v.isData3DTexture?S.setTexture3D(v,0):v.isDataArrayTexture||v.isCompressedArrayTexture?S.setTexture2DArray(v,0):S.setTexture2D(v,0),fe.unbindTexture()},this.resetState=function(){P=0,A=0,T=null,fe.reset(),Le.reset()},typeof __THREE_DEVTOOLS__<"u"&&__THREE_DEVTOOLS__.dispatchEvent(new CustomEvent("observe",{detail:this}))}get coordinateSystem(){return Nn}get outputColorSpace(){return this._outputColorSpace}set outputColorSpace(e){this._outputColorSpace=e;let t=this.getContext();t.drawingBufferColorSpace=e===eh?"display-p3":"srgb",t.unpackColorSpace=Ye.workingColorSpace===ra?"display-p3":"srgb"}get outputEncoding(){return console.warn("THREE.WebGLRenderer: Property .outputEncoding has been removed. Use .outputColorSpace instead."),this.outputColorSpace===yt?Ni:bm}set outputEncoding(e){console.warn("THREE.WebGLRenderer: Property .outputEncoding has been removed. Use .outputColorSpace instead."),this.outputColorSpace=e===Ni?yt:On}get useLegacyLights(){return console.warn("THREE.WebGLRenderer: The property .useLegacyLights has been deprecated. Migrate your lighting according to the following guide: https://discourse.threejs.org/t/updates-to-lighting-in-three-js-r155/53733."),this._useLegacyLights}set useLegacyLights(e){console.warn("THREE.WebGLRenderer: The property .useLegacyLights has been deprecated. Migrate your lighting according to the following guide: https://discourse.threejs.org/t/updates-to-lighting-in-three-js-r155/53733."),this._useLegacyLights=e}},Vc=class extends zc{};Vc.prototype.isWebGL1Renderer=!0;function Oo(n,e,t){return!n||!t&&n.constructor===e?n:typeof e.BYTES_PER_ELEMENT=="number"?new e(n):Array.prototype.slice.call(n)}function xE(n){return ArrayBuffer.isView(n)&&!(n instanceof DataView)}var Ds=class{constructor(e,t,i,s){this.parameterPositions=e,this._cachedIndex=0,this.resultBuffer=s!==void 0?s:new t.constructor(i),this.sampleValues=t,this.valueSize=i,this.settings=null,this.DefaultSettings_={}}evaluate(e){let t=this.parameterPositions,i=this._cachedIndex,s=t[i],r=t[i-1];n:{e:{let o;t:{i:if(!(e<s)){for(let a=i+2;;){if(s===void 0){if(e<r)break i;return i=t.length,this._cachedIndex=i,this.copySampleValue_(i-1)}if(i===a)break;if(r=s,s=t[++i],e<s)break e}o=t.length;break t}if(!(e>=r)){let a=t[1];e<a&&(i=2,r=a);for(let l=i-2;;){if(r===void 0)return this._cachedIndex=0,this.copySampleValue_(0);if(i===l)break;if(s=r,r=t[--i-1],e>=r)break e}o=i,i=0;break t}break n}for(;i<o;){let a=i+o>>>1;e<t[a]?o=a:i=a+1}if(s=t[i],r=t[i-1],r===void 0)return this._cachedIndex=0,this.copySampleValue_(0);if(s===void 0)return i=t.length,this._cachedIndex=i,this.copySampleValue_(i-1)}this._cachedIndex=i,this.intervalChanged_(i,r,s)}return this.interpolate_(i,r,e,s)}getSettings_(){return this.settings||this.DefaultSettings_}copySampleValue_(e){let t=this.resultBuffer,i=this.sampleValues,s=this.valueSize,r=e*s;for(let o=0;o!==s;++o)t[o]=i[r+o];return t}interpolate_(){throw new Error("call to abstract method")}intervalChanged_(){}},Hc=class extends Ds{constructor(e,t,i,s){super(e,t,i,s),this._weightPrev=-0,this._offsetPrev=-0,this._weightNext=-0,this._offsetNext=-0,this.DefaultSettings_={endingStart:Ep,endingEnd:Ep}}intervalChanged_(e,t,i){let s=this.parameterPositions,r=e-2,o=e+1,a=s[r],l=s[o];if(a===void 0)switch(this.getSettings_().endingStart){case bp:r=e,a=2*t-i;break;case Tp:r=s.length-2,a=t+s[r]-s[r+1];break;default:r=e,a=i}if(l===void 0)switch(this.getSettings_().endingEnd){case bp:o=e,l=2*i-t;break;case Tp:o=1,l=i+s[1]-s[0];break;default:o=e-1,l=t}let c=(i-t)*.5,h=this.valueSize;this._weightPrev=c/(t-a),this._weightNext=c/(l-i),this._offsetPrev=r*h,this._offsetNext=o*h}interpolate_(e,t,i,s){let r=this.resultBuffer,o=this.sampleValues,a=this.valueSize,l=e*a,c=l-a,h=this._offsetPrev,u=this._offsetNext,f=this._weightPrev,d=this._weightNext,g=(i-t)/(s-t),_=g*g,m=_*g,p=-f*m+2*f*_-f*g,E=(1+f)*m+(-1.5-2*f)*_+(-.5+f)*g+1,x=(-1-d)*m+(1.5+d)*_+.5*g,b=d*m-d*_;for(let P=0;P!==a;++P)r[P]=p*o[h+P]+E*o[c+P]+x*o[l+P]+b*o[u+P];return r}},Gc=class extends Ds{constructor(e,t,i,s){super(e,t,i,s)}interpolate_(e,t,i,s){let r=this.resultBuffer,o=this.sampleValues,a=this.valueSize,l=e*a,c=l-a,h=(i-t)/(s-t),u=1-h;for(let f=0;f!==a;++f)r[f]=o[c+f]*u+o[l+f]*h;return r}},Wc=class extends Ds{constructor(e,t,i,s){super(e,t,i,s)}interpolate_(e){return this.copySampleValue_(e-1)}},ln=class{constructor(e,t,i,s){if(e===void 0)throw new Error("THREE.KeyframeTrack: track name is undefined");if(t===void 0||t.length===0)throw new Error("THREE.KeyframeTrack: no keyframes in track named "+e);this.name=e,this.times=Oo(t,this.TimeBufferType),this.values=Oo(i,this.ValueBufferType),this.setInterpolation(s||this.DefaultInterpolation)}static toJSON(e){let t=e.constructor,i;if(t.toJSON!==this.toJSON)i=t.toJSON(e);else{i={name:e.name,times:Oo(e.times,Array),values:Oo(e.values,Array)};let s=e.getInterpolation();s!==e.DefaultInterpolation&&(i.interpolation=s)}return i.type=e.ValueTypeName,i}InterpolantFactoryMethodDiscrete(e){return new Wc(this.times,this.values,this.getValueSize(),e)}InterpolantFactoryMethodLinear(e){return new Gc(this.times,this.values,this.getValueSize(),e)}InterpolantFactoryMethodSmooth(e){return new Hc(this.times,this.values,this.getValueSize(),e)}setInterpolation(e){let t;switch(e){case ko:t=this.InterpolantFactoryMethodDiscrete;break;case zo:t=this.InterpolantFactoryMethodLinear;break;case Wl:t=this.InterpolantFactoryMethodSmooth;break}if(t===void 0){let i="unsupported interpolation for "+this.ValueTypeName+" keyframe track named "+this.name;if(this.createInterpolant===void 0)if(e!==this.DefaultInterpolation)this.setInterpolation(this.DefaultInterpolation);else throw new Error(i);return console.warn("THREE.KeyframeTrack:",i),this}return this.createInterpolant=t,this}getInterpolation(){switch(this.createInterpolant){case this.InterpolantFactoryMethodDiscrete:return ko;case this.InterpolantFactoryMethodLinear:return zo;case this.InterpolantFactoryMethodSmooth:return Wl}}getValueSize(){return this.values.length/this.times.length}shift(e){if(e!==0){let t=this.times;for(let i=0,s=t.length;i!==s;++i)t[i]+=e}return this}scale(e){if(e!==1){let t=this.times;for(let i=0,s=t.length;i!==s;++i)t[i]*=e}return this}trim(e,t){let i=this.times,s=i.length,r=0,o=s-1;for(;r!==s&&i[r]<e;)++r;for(;o!==-1&&i[o]>t;)--o;if(++o,r!==0||o!==s){r>=o&&(o=Math.max(o,1),r=o-1);let a=this.getValueSize();this.times=i.slice(r,o),this.values=this.values.slice(r*a,o*a)}return this}validate(){let e=!0,t=this.getValueSize();t-Math.floor(t)!==0&&(console.error("THREE.KeyframeTrack: Invalid value size in track.",this),e=!1);let i=this.times,s=this.values,r=i.length;r===0&&(console.error("THREE.KeyframeTrack: Track is empty.",this),e=!1);let o=null;for(let a=0;a!==r;a++){let l=i[a];if(typeof l=="number"&&isNaN(l)){console.error("THREE.KeyframeTrack: Time is not a valid number.",this,a,l),e=!1;break}if(o!==null&&o>l){console.error("THREE.KeyframeTrack: Out of order keys.",this,a,l,o),e=!1;break}o=l}if(s!==void 0&&xE(s))for(let a=0,l=s.length;a!==l;++a){let c=s[a];if(isNaN(c)){console.error("THREE.KeyframeTrack: Value is not a valid number.",this,a,c),e=!1;break}}return e}optimize(){let e=this.times.slice(),t=this.values.slice(),i=this.getValueSize(),s=this.getInterpolation()===Wl,r=e.length-1,o=1;for(let a=1;a<r;++a){let l=!1,c=e[a],h=e[a+1];if(c!==h&&(a!==1||c!==e[0]))if(s)l=!0;else{let u=a*i,f=u-i,d=u+i;for(let g=0;g!==i;++g){let _=t[u+g];if(_!==t[f+g]||_!==t[d+g]){l=!0;break}}}if(l){if(a!==o){e[o]=e[a];let u=a*i,f=o*i;for(let d=0;d!==i;++d)t[f+d]=t[u+d]}++o}}if(r>0){e[o]=e[r];for(let a=r*i,l=o*i,c=0;c!==i;++c)t[l+c]=t[a+c];++o}return o!==e.length?(this.times=e.slice(0,o),this.values=t.slice(0,o*i)):(this.times=e,this.values=t),this}clone(){let e=this.times.slice(),t=this.values.slice(),i=this.constructor,s=new i(this.name,e,t);return s.createInterpolant=this.createInterpolant,s}};ln.prototype.TimeBufferType=Float32Array;ln.prototype.ValueBufferType=Float32Array;ln.prototype.DefaultInterpolation=zo;var Oi=class extends ln{};Oi.prototype.ValueTypeName="bool";Oi.prototype.ValueBufferType=Array;Oi.prototype.DefaultInterpolation=ko;Oi.prototype.InterpolantFactoryMethodLinear=void 0;Oi.prototype.InterpolantFactoryMethodSmooth=void 0;var qc=class extends ln{};qc.prototype.ValueTypeName="color";var Xc=class extends ln{};Xc.prototype.ValueTypeName="number";var Yc=class extends Ds{constructor(e,t,i,s){super(e,t,i,s)}interpolate_(e,t,i,s){let r=this.resultBuffer,o=this.sampleValues,a=this.valueSize,l=(i-t)/(s-t),c=e*a;for(let h=c+a;c!==h;c+=4)li.slerpFlat(r,0,o,c-a,o,c,l);return r}},br=class extends ln{InterpolantFactoryMethodLinear(e){return new Yc(this.times,this.values,this.getValueSize(),e)}};br.prototype.ValueTypeName="quaternion";br.prototype.DefaultInterpolation=zo;br.prototype.InterpolantFactoryMethodSmooth=void 0;var Bi=class extends ln{};Bi.prototype.ValueTypeName="string";Bi.prototype.ValueBufferType=Array;Bi.prototype.DefaultInterpolation=ko;Bi.prototype.InterpolantFactoryMethodLinear=void 0;Bi.prototype.InterpolantFactoryMethodSmooth=void 0;var Zc=class extends ln{};Zc.prototype.ValueTypeName="vector";var Jc=class{constructor(e,t,i){let s=this,r=!1,o=0,a=0,l,c=[];this.onStart=void 0,this.onLoad=e,this.onProgress=t,this.onError=i,this.itemStart=function(h){a++,r===!1&&s.onStart!==void 0&&s.onStart(h,o,a),r=!0},this.itemEnd=function(h){o++,s.onProgress!==void 0&&s.onProgress(h,o,a),o===a&&(r=!1,s.onLoad!==void 0&&s.onLoad())},this.itemError=function(h){s.onError!==void 0&&s.onError(h)},this.resolveURL=function(h){return l?l(h):h},this.setURLModifier=function(h){return l=h,this},this.addHandler=function(h,u){return c.push(h,u),this},this.removeHandler=function(h){let u=c.indexOf(h);return u!==-1&&c.splice(u,2),this},this.getHandler=function(h){for(let u=0,f=c.length;u<f;u+=2){let d=c[u],g=c[u+1];if(d.global&&(d.lastIndex=0),d.test(h))return g}return null}}},vE=new Jc,$c=class{constructor(e){this.manager=e!==void 0?e:vE,this.crossOrigin="anonymous",this.withCredentials=!1,this.path="",this.resourcePath="",this.requestHeader={}}load(){}loadAsync(e,t){let i=this;return new Promise(function(s,r){i.load(e,s,t,r)})}parse(){}setCrossOrigin(e){return this.crossOrigin=e,this}setWithCredentials(e){return this.withCredentials=e,this}setPath(e){return this.path=e,this}setResourcePath(e){return this.resourcePath=e,this}setRequestHeader(e){return this.requestHeader=e,this}};$c.DEFAULT_MATERIAL_NAME="__DEFAULT";var nh="\\[\\]\\.:\\/",ME=new RegExp("["+nh+"]","g"),ih="[^"+nh+"]",SE="[^"+nh.replace("\\.","")+"]",wE=/((?:WC+[\/:])*)/.source.replace("WC",ih),EE=/(WCOD+)?/.source.replace("WCOD",SE),bE=/(?:\.(WC+)(?:\[(.+)\])?)?/.source.replace("WC",ih),TE=/\.(WC+)(?:\[(.+)\])?/.source.replace("WC",ih),AE=new RegExp("^"+wE+EE+bE+TE+"$"),CE=["material","materials","bones","map"],Kc=class{constructor(e,t,i){let s=i||tt.parseTrackName(t);this._targetGroup=e,this._bindings=e.subscribe_(t,s)}getValue(e,t){this.bind();let i=this._targetGroup.nCachedObjects_,s=this._bindings[i];s!==void 0&&s.getValue(e,t)}setValue(e,t){let i=this._bindings;for(let s=this._targetGroup.nCachedObjects_,r=i.length;s!==r;++s)i[s].setValue(e,t)}bind(){let e=this._bindings;for(let t=this._targetGroup.nCachedObjects_,i=e.length;t!==i;++t)e[t].bind()}unbind(){let e=this._bindings;for(let t=this._targetGroup.nCachedObjects_,i=e.length;t!==i;++t)e[t].unbind()}},tt=class n{constructor(e,t,i){this.path=t,this.parsedPath=i||n.parseTrackName(t),this.node=n.findNode(e,this.parsedPath.nodeName),this.rootNode=e,this.getValue=this._getValue_unbound,this.setValue=this._setValue_unbound}static create(e,t,i){return e&&e.isAnimationObjectGroup?new n.Composite(e,t,i):new n(e,t,i)}static sanitizeNodeName(e){return e.replace(/\s/g,"_").replace(ME,"")}static parseTrackName(e){let t=AE.exec(e);if(t===null)throw new Error("PropertyBinding: Cannot parse trackName: "+e);let i={nodeName:t[2],objectName:t[3],objectIndex:t[4],propertyName:t[5],propertyIndex:t[6]},s=i.nodeName&&i.nodeName.lastIndexOf(".");if(s!==void 0&&s!==-1){let r=i.nodeName.substring(s+1);CE.indexOf(r)!==-1&&(i.nodeName=i.nodeName.substring(0,s),i.objectName=r)}if(i.propertyName===null||i.propertyName.length===0)throw new Error("PropertyBinding: can not parse propertyName from trackName: "+e);return i}static findNode(e,t){if(t===void 0||t===""||t==="."||t===-1||t===e.name||t===e.uuid)return e;if(e.skeleton){let i=e.skeleton.getBoneByName(t);if(i!==void 0)return i}if(e.children){let i=function(r){for(let o=0;o<r.length;o++){let a=r[o];if(a.name===t||a.uuid===t)return a;let l=i(a.children);if(l)return l}return null},s=i(e.children);if(s)return s}return null}_getValue_unavailable(){}_setValue_unavailable(){}_getValue_direct(e,t){e[t]=this.targetObject[this.propertyName]}_getValue_array(e,t){let i=this.resolvedProperty;for(let s=0,r=i.length;s!==r;++s)e[t++]=i[s]}_getValue_arrayElement(e,t){e[t]=this.resolvedProperty[this.propertyIndex]}_getValue_toArray(e,t){this.resolvedProperty.toArray(e,t)}_setValue_direct(e,t){this.targetObject[this.propertyName]=e[t]}_setValue_direct_setNeedsUpdate(e,t){this.targetObject[this.propertyName]=e[t],this.targetObject.needsUpdate=!0}_setValue_direct_setMatrixWorldNeedsUpdate(e,t){this.targetObject[this.propertyName]=e[t],this.targetObject.matrixWorldNeedsUpdate=!0}_setValue_array(e,t){let i=this.resolvedProperty;for(let s=0,r=i.length;s!==r;++s)i[s]=e[t++]}_setValue_array_setNeedsUpdate(e,t){let i=this.resolvedProperty;for(let s=0,r=i.length;s!==r;++s)i[s]=e[t++];this.targetObject.needsUpdate=!0}_setValue_array_setMatrixWorldNeedsUpdate(e,t){let i=this.resolvedProperty;for(let s=0,r=i.length;s!==r;++s)i[s]=e[t++];this.targetObject.matrixWorldNeedsUpdate=!0}_setValue_arrayElement(e,t){this.resolvedProperty[this.propertyIndex]=e[t]}_setValue_arrayElement_setNeedsUpdate(e,t){this.resolvedProperty[this.propertyIndex]=e[t],this.targetObject.needsUpdate=!0}_setValue_arrayElement_setMatrixWorldNeedsUpdate(e,t){this.resolvedProperty[this.propertyIndex]=e[t],this.targetObject.matrixWorldNeedsUpdate=!0}_setValue_fromArray(e,t){this.resolvedProperty.fromArray(e,t)}_setValue_fromArray_setNeedsUpdate(e,t){this.resolvedProperty.fromArray(e,t),this.targetObject.needsUpdate=!0}_setValue_fromArray_setMatrixWorldNeedsUpdate(e,t){this.resolvedProperty.fromArray(e,t),this.targetObject.matrixWorldNeedsUpdate=!0}_getValue_unbound(e,t){this.bind(),this.getValue(e,t)}_setValue_unbound(e,t){this.bind(),this.setValue(e,t)}bind(){let e=this.node,t=this.parsedPath,i=t.objectName,s=t.propertyName,r=t.propertyIndex;if(e||(e=n.findNode(this.rootNode,t.nodeName),this.node=e),this.getValue=this._getValue_unavailable,this.setValue=this._setValue_unavailable,!e){console.warn("THREE.PropertyBinding: No target node found for track: "+this.path+".");return}if(i){let c=t.objectIndex;switch(i){case"materials":if(!e.material){console.error("THREE.PropertyBinding: Can not bind to material as node does not have a material.",this);return}if(!e.material.materials){console.error("THREE.PropertyBinding: Can not bind to material.materials as node.material does not have a materials array.",this);return}e=e.material.materials;break;case"bones":if(!e.skeleton){console.error("THREE.PropertyBinding: Can not bind to bones as node does not have a skeleton.",this);return}e=e.skeleton.bones;for(let h=0;h<e.length;h++)if(e[h].name===c){c=h;break}break;case"map":if("map"in e){e=e.map;break}if(!e.material){console.error("THREE.PropertyBinding: Can not bind to material as node does not have a material.",this);return}if(!e.material.map){console.error("THREE.PropertyBinding: Can not bind to material.map as node.material does not have a map.",this);return}e=e.material.map;break;default:if(e[i]===void 0){console.error("THREE.PropertyBinding: Can not bind to objectName of node undefined.",this);return}e=e[i]}if(c!==void 0){if(e[c]===void 0){console.error("THREE.PropertyBinding: Trying to bind to objectIndex of objectName, but is undefined.",this,e);return}e=e[c]}}let o=e[s];if(o===void 0){let c=t.nodeName;console.error("THREE.PropertyBinding: Trying to update property for track: "+c+"."+s+" but it wasn't found.",e);return}let a=this.Versioning.None;this.targetObject=e,e.needsUpdate!==void 0?a=this.Versioning.NeedsUpdate:e.matrixWorldNeedsUpdate!==void 0&&(a=this.Versioning.MatrixWorldNeedsUpdate);let l=this.BindingType.Direct;if(r!==void 0){if(s==="morphTargetInfluences"){if(!e.geometry){console.error("THREE.PropertyBinding: Can not bind to morphTargetInfluences because node does not have a geometry.",this);return}if(!e.geometry.morphAttributes){console.error("THREE.PropertyBinding: Can not bind to morphTargetInfluences because node does not have a geometry.morphAttributes.",this);return}e.morphTargetDictionary[r]!==void 0&&(r=e.morphTargetDictionary[r])}l=this.BindingType.ArrayElement,this.resolvedProperty=o,this.propertyIndex=r}else o.fromArray!==void 0&&o.toArray!==void 0?(l=this.BindingType.HasFromToArray,this.resolvedProperty=o):Array.isArray(o)?(l=this.BindingType.EntireArray,this.resolvedProperty=o):this.propertyName=s;this.getValue=this.GetterByBindingType[l],this.setValue=this.SetterByBindingTypeAndVersioning[l][a]}unbind(){this.node=null,this.getValue=this._getValue_unbound,this.setValue=this._setValue_unbound}};tt.Composite=Kc;tt.prototype.BindingType={Direct:0,EntireArray:1,ArrayElement:2,HasFromToArray:3};tt.prototype.Versioning={None:0,NeedsUpdate:1,MatrixWorldNeedsUpdate:2};tt.prototype.GetterByBindingType=[tt.prototype._getValue_direct,tt.prototype._getValue_array,tt.prototype._getValue_arrayElement,tt.prototype._getValue_toArray];tt.prototype.SetterByBindingTypeAndVersioning=[[tt.prototype._setValue_direct,tt.prototype._setValue_direct_setNeedsUpdate,tt.prototype._setValue_direct_setMatrixWorldNeedsUpdate],[tt.prototype._setValue_array,tt.prototype._setValue_array_setNeedsUpdate,tt.prototype._setValue_array_setMatrixWorldNeedsUpdate],[tt.prototype._setValue_arrayElement,tt.prototype._setValue_arrayElement_setNeedsUpdate,tt.prototype._setValue_arrayElement_setMatrixWorldNeedsUpdate],[tt.prototype._setValue_fromArray,tt.prototype._setValue_fromArray_setNeedsUpdate,tt.prototype._setValue_fromArray_setMatrixWorldNeedsUpdate]];var IT=new Float32Array(1);var pm=new R,Bo=new R,Ft=class{constructor(e=new R,t=new R){this.start=e,this.end=t}set(e,t){return this.start.copy(e),this.end.copy(t),this}copy(e){return this.start.copy(e.start),this.end.copy(e.end),this}getCenter(e){return e.addVectors(this.start,this.end).multiplyScalar(.5)}delta(e){return e.subVectors(this.end,this.start)}distanceSq(){return this.start.distanceToSquared(this.end)}distance(){return this.start.distanceTo(this.end)}at(e,t){return this.delta(t).multiplyScalar(e).add(this.start)}closestPointToPointParameter(e,t){pm.subVectors(e,this.start),Bo.subVectors(this.end,this.start);let i=Bo.dot(Bo),r=Bo.dot(pm)/i;return t&&(r=It(r,0,1)),r}closestPointToPoint(e,t,i){let s=this.closestPointToPointParameter(e,t);return this.delta(i).multiplyScalar(s).add(this.start)}applyMatrix4(e){return this.start.applyMatrix4(e),this.end.applyMatrix4(e),this}equals(e){return e.start.equals(this.start)&&e.end.equals(this.end)}clone(){return new this.constructor().copy(this)}};typeof __THREE_DEVTOOLS__<"u"&&__THREE_DEVTOOLS__.dispatchEvent(new CustomEvent("register",{detail:{revision:jc}}));typeof window<"u"&&(window.__THREE__?console.warn("WARNING: Multiple instances of Three.js being imported."):window.__THREE__=jc);var Om=10.43,cn=(n,e)=>e?e.rim(n):Om-Math.hypot(n.x,n.z),sh=(n,e)=>{let t=new R(n.x,0,n.z).normalize();return e?.rim(n,t),t};function Ar(n,e){return cn(n.pos,e)>=0||n.suspended?!1:n.pos.y<=0||!!n.force&&!n.force.pull&&n.kick.dot(sh(n.pos,e))>1.3}function Bm(n,e,t){let i=cn(n.pos,t);if(i>2.65)return;let s=sh(n.pos,t),r=e.dot(s);r>0&&e.addScaledVector(s,-r*Math.min(1,(2.65-i)/1.8)),i<1.38&&e.addScaledVector(s,-(1.38-i)*2.65)}function rh(n,e){let t=sh(n.pos,e),i=n.vel.clone().add(n.kick).setY(0).multiplyScalar(.78).clampLength(0,8.5);i.addScaledVector(t,Math.max(0,2.1-i.dot(t)));let s=e?n.pos.clone().setY(0).addScaledVector(t,e.rim(n.pos)):t.clone().multiplyScalar(Om);i.y=Math.min(2.6,n.air),n.fall={age:0,n:t,v:i,entry:s,turn:t.x*Math.sin(n.yaw)+t.z*Math.cos(n.yaw)>0?1:-1},n.leap=null,n.sprint=0,n.force=n.atk=null,n.guard=n.flip=n.thrown=n.suspended=!1,n.stun=n.dodge=n.cast=n.shield=n.run=n.air=0,n.vel.setScalar(0),n.kick.setScalar(0),n.hp=0,n.dead=.001}function Bs(n,e,t){let i=e.fall;if(!i||e.pos.y<-23)return;i.age+=t;let s=t*(n.plunge===e?.77:1);e.dead+=s,e.yaw+=s*.84*i.turn,i.v.y-=19*s,e.pos.addScaledVector(i.v,s);let r=Math.exp(-.78*s);i.v.x*=r,i.v.z*=r,!i.splash&&e.pos.y<-6.35&&(n.field?.theme??n.s.land)===0&&(i.splash=!0,n.emit("sink",e))}var kn=n=>new R(Math.sin(n),0,Math.cos(n)),Fm=new R(0,1,0),Fi=(n,e=0,t=1)=>Math.max(e,Math.min(n,t)),km=n=>Fi(n)**2*(3-2*Fi(n)),RE=n=>n.boss?1.64:[1,.83,1.19][n.id%3]||1;function Cr(n,e){let t=.145+e%3*.035;return{home:n.clone().setY(t),pos:n.setY(t),radius:t,mass:(t/.16)**2,busy:!1,vel:new R,spin:new R,angle:new R}}function zm(n,e){let t=n.p,i=kn(t.castYaw),s=e==="pull",r={kind:"wave",age:0,origin:t.pos.clone(),pull:s,forward:i,seen:new Set,range:s?13:8};n.waves.push(r),t.kick.addScaledVector(i,s?.41:-.82)}function PE(n,e,t){if(e.age+=t,e.age<.072)return;let i=(e.age-.072)*32;for(let s of[...n.active,...n.rocks]){if(e.seen.has(s)||s.busy&&s.radius)continue;let r=s.pos.clone().sub(e.origin).setY(0),o=r.length();if(o>e.range||o>i)continue;let a=r.normalize(),l=a.dot(e.forward);if(l<.54||n.field?.cast(e.origin.clone().setY(1.31),s.pos.clone().setY(s.radius||1.23)))continue;e.seen.add(s),s.radius&&n.online&&(s.owner=n.p.seat);let c=(.52+.48*l)*Fi(1.17-.59*o/e.range,.48,1);if(s.radius){s.vel.addScaledVector(a,(e.pull?-8:10)*c/s.mass),s.vel.y=3.35*c/s.mass,s.spin.set(3.2,2,-1.7).multiplyScalar(c/s.mass);continue}if(s.dodge>.08||s.shield||(s.guard&&(c*=.62,s.st=Math.max(0,s.st-15)),c/=RE(s),n.damage(n.p,s,e.pull?5:10,0,.4,"force"),!s.alive))continue;s.atk=null,s.vel.multiplyScalar(.23);let h=Fi(.39+o*.041,.52,.925);s.force={pull:e.pull,source:n.p,dir:a.clone(),strength:c,age:0,landed:!1,duration:h},s.stun=Math.max(s.stun,e.pull?Math.max(.69,h+.05):.64),n.emit("skid",s)}}function Vm(n,e,t){let i=e.force;if(!i)return;if(i.age+=t,!e.alive||i.age>1.15){e.force=null;return}let s=i.age,r=i.strength;if(i.pull){if(s<(i.duration??.61)){let o=(i.source||n.p).pos.clone().sub(e.pos).setY(0),a=o.length(),l=Math.max(0,a-1.54),c=Fi(((i.duration??.61)-s)/.16),h=Math.min(22.8*Math.sqrt(r),l*12.7),u=o.normalize().multiplyScalar(h*c);e.kick.lerp(u,1-Math.exp(-t*(l<1.6||c<1?45:20))),l<1.35&&e.kick.dot(o)>0&&e.kick.clampLength(0,Math.max(0,l*14)),s<.137&&(e.air+=t*31*r*Math.sin(Math.PI*s/.137))}}else if(s<.128){let o=Math.sin(Math.PI*s/.128)*t/.0815*r;e.kick.addScaledVector(i.dir,13.18*o),e.air+=5.15*o}}function Hm(n,e,t){e.busy=!0,e.vel.setScalar(0),e.spin.set(1.5,-1,1),n.online&&(e.owner=n.p.seat),e.lift={age:0,start:e.pos.clone(),f:t}}function aa(n,e){e.gone=!0,e.busy=!1,n.emit("smash",n.p,e,e.pos.clone())}function LE(n,e,t,i){let s=e.vel,r=e.pos;if(e.reset>0){e.reset-=t,e.reset<=0&&(r.copy(e.home),s.setScalar(0),e.spin.setScalar(0),e.flight=e.busy=!1);return}if(e.lift){let o=e.lift,a=o.age+=t,l=o.f,c=o.start.clone().addScaledVector(kn(n.p.castYaw),.32).setY(1.89+.083*Math.sin(13*a));if(a<=.38&&r.lerpVectors(o.start,c,km(a/.31)),a>.38&&i.rock&&a<3.2&&n.p.alive&&!n.p.stun&&n.p.en>t*4){let h=n.p,u=n.locked&&n.target?.alive?Math.atan2(n.target.pos.x-h.pos.x,n.target.pos.z-h.pos.z):n.view;h.cast=.22,h.castYaw=u,h.en-=t*4,h.regen=.85;let f=h.pos.clone().addScaledVector(kn(u),1.08).addScaledVector(kn(u+Math.PI/2),.86);f.y+=1.55+.103*Math.sin(a*5.2),r.lerp(f,1-Math.exp(-t*5.6)),o.held=!0;return}if(a>.38){if(n.p.stun||!n.p.alive){e.busy=!1,e.lift=null;return}o.held&&(l=n.selectTarget()||l,!n.locked&&(kn(n.view).dot(l.pos.clone().sub(n.p.pos).normalize())<.57||n.field&&l.pos.distanceTo(n.p.pos)>14)&&(l={pos:n.p.pos.clone().addScaledVector(kn(n.view),8),vel:new R}));let h=l.pos.clone().addScaledVector(Fm,1.09),u=Fi(r.distanceTo(h)/14,.2,.79);h.addScaledVector(l.vel,u*.78),s.copy(h).sub(r).divideScalar(u),s.y+=9.5*u,e.spin.set(7,-3.6,2.1),e.lift=null,e.flight=!0,n.emit("woosh",e)}}else if(s.lengthSq()>1e-4||r.y>e.radius+1e-4){if(s.y-=19*t,r.addScaledVector(s,t),n.field&&s.lengthSq()>.1){let o=n.field.cast(r.clone().addScaledVector(s,-t),r,e.radius);if(o){if(s.length()>5&&n.field.destroy(n,o.o,o.hit,n.p),e.crate&&e.flight)return aa(n,e);o.o.broken||(r.addScaledVector(s,-t),s.multiplyScalar(-.34))}}if(cn(r,n.field)<0&&r.y<=e.radius){if(e.busy=!0,e.flight=!1,e.crate&&r.y<-5)return aa(n,e);r.y<-12&&(e.reset=3.2);return}for(let o of n.active){if(!e.flight&&s.length()<4)break;let a=o.pos.clone();if(a.y+=Fi(r.y-a.y,.2,1.75),r.distanceTo(a)>e.radius+.29)continue;let l=r.clone().sub(a).normalize(),c=-s.dot(l);if(c<=0)continue;let h=e.flight;if(n.damage(n.p,o,h?e.crate?38:27:6,Math.min(e.crate?11:7,c*(e.crate?.88:.62)),h?.64:.23,"rock",r.clone()),n.emit("thump",e),e.crate)return aa(n,e);s.addScaledVector(l,1.36*c).multiplyScalar(.53),s.y+=1.46,e.flight=e.busy=!1;break}if(r.y<=e.radius){if(e.crate)return aa(n,e);s.y<-2&&n.emit("skid",e),r.y=e.radius,s.y=s.y<-.95?-s.y*.33:0,e.flight=e.busy=!1,s.multiplyScalar(Math.exp(-t*5.7)),e.spin.multiplyScalar(Math.exp(-t*7)),s.lengthSq()<.004&&(s.setScalar(0),e.spin.setScalar(0))}}e.angle.addScaledVector(e.spin,t)}function la(n,e,t){for(let i of n.waves)PE(n,i,e);n.waves=n.waves.filter(i=>i.age<.58);for(let i=n.rocks.length-1;i>=0;i--){let s=n.rocks[i];n.online&&(s.owner??0)!==n.p.seat||(LE(n,s,e,t),s.gone&&n.rocks.splice(i,1))}}function Gm(n,e,t){let i=n.p,s=kn(i.yaw-Math.PI/2);e.release||(e.release=e.start.clone().addScaledVector(s,.4).addScaledVector(kn(i.yaw),.4),e.aim.addScaledVector(e.f.vel,.27),e.curve=e.aim.clone().sub(e.release).setY(0).normalize().cross(Fm)),n.grip?.f===e.f&&e.f.alive&&t<.55&&e.aim.copy(e.f.pos);let r=i.pos.clone().addScaledVector(s,.4).addScaledVector(kn(i.yaw),.4),o=km(t);e.pos.lerpVectors(e.release,r,o).lerp(e.aim,Math.sin(o*Math.PI)),e.pos.addScaledVector(e.curve,Math.sin(o*2*Math.PI)*.52),e.pos.y+=1.1+.29*Math.sin(Math.PI*o)}var IE=[["\u041A\u0443\u0437\u043D\u0438 \u0418\u043B\u0430\u0440\u0430","\u041C\u043E\u0441\u0442\u044B \u043C\u0430\u0433\u043C\u044B","\u0427\u0451\u0440\u043D\u044B\u0439 \u0432\u043E\u0434\u043E\u0441\u0431\u0440\u043E\u0441","\u0412\u0443\u043B\u043A\u0430\u043D\u0438\u0447\u0435\u0441\u043A\u0438\u0435 \u0434\u043E\u043A\u0438","\u041F\u0435\u043F\u0435\u043B\u044C\u043D\u0430\u044F \u0446\u0438\u0442\u0430\u0434\u0435\u043B\u044C"],["\u0412\u043D\u0443\u0442\u0440\u0435\u043D\u043D\u0435\u0435 \u043A\u043E\u043B\u044C\u0446\u043E","\u041B\u0443\u0447\u0435\u0432\u043E\u0439 \u0440\u0435\u0430\u043A\u0442\u043E\u0440","\u0410\u043D\u0433\u0430\u0440 \u043F\u0435\u0440\u0435\u0445\u0432\u0430\u0442\u0447\u0438\u043A\u043E\u0432","\u0428\u0430\u0445\u0442\u0430 \u0433\u0438\u043F\u0435\u0440\u044F\u0434\u0440\u0430","\u0412\u0435\u0440\u0444\u0438 \u0437\u0430\u0442\u043C\u0435\u043D\u0438\u044F"],["\u0414\u0432\u043E\u0440 \u0442\u044B\u0441\u044F\u0447\u0438 \u0441\u0442\u0443\u043F\u0435\u043D\u0435\u0439","\u0417\u0430\u043B \u0441\u043E\u0432\u0435\u0442\u0430","\u0417\u0430\u0442\u043E\u043F\u043B\u0435\u043D\u043D\u044B\u0439 \u0430\u0440\u0445\u0438\u0432","\u041E\u0431\u0438\u0442\u0435\u043B\u044C \u0441\u0442\u0440\u0430\u0436\u0435\u0439","\u0421\u0432\u044F\u0442\u0438\u043B\u0438\u0449\u0435 \u0433\u0440\u043E\u0437\u044B"],["\u041D\u0438\u0436\u043D\u0438\u0439 \u044F\u0440\u0443\u0441","\u041F\u043E\u0440\u0442 \u043D\u0430\u0434 \u043E\u0431\u043B\u0430\u043A\u0430\u043C\u0438","\u0421\u0430\u0434\u044B \u0441\u0435\u043D\u0430\u0442\u0430","\u0411\u0430\u0448\u043D\u0438 \u0421\u0438\u043D\u0434\u0438\u043A\u0430\u0442\u0430","\u0412\u043E\u0437\u0434\u0443\u0448\u043D\u044B\u0439 \u0432\u043E\u043A\u0437\u0430\u043B"],["\u0421\u0435\u0432\u0435\u0440\u043D\u044B\u0439 \u0431\u0443\u043D\u043A\u0435\u0440","\u041B\u0435\u0434\u044F\u043D\u0430\u044F \u0442\u0440\u0430\u043D\u0448\u0435\u044F","\u041F\u0438\u043A \u043E\u0431\u0441\u0435\u0440\u0432\u0430\u0442\u043E\u0440\u0438\u0438","\u041B\u043E\u0433\u043E\u0432\u043E \u0438\u0437\u0433\u043D\u0430\u043D\u043D\u0438\u043A\u043E\u0432","\u041F\u043E\u043B\u044F\u0440\u043D\u044B\u0439 \u0431\u0430\u0441\u0442\u0438\u043E\u043D"],["\u041B\u0443\u043D\u043D\u0430\u044F \u0437\u0430\u0441\u0442\u0430\u0432\u0430","\u0414\u0435\u0440\u0435\u0432\u043D\u044F \u043D\u0430 \u0441\u043A\u0430\u043B\u0430\u0445","\u041B\u0435\u0441\u043D\u043E\u0439 \u0433\u0435\u043D\u0435\u0440\u0430\u0442\u043E\u0440","\u0414\u043E\u043B\u0438\u043D\u0430 \u0438\u0441\u043F\u043E\u043B\u0438\u043D\u043E\u0432","\u0420\u0443\u0438\u043D\u044B \u043F\u0435\u0440\u0432\u043E\u0433\u043E \u043E\u0440\u0434\u0435\u043D\u0430"]],VT=IE.flat(),ki=18,Xm=[3,5,7],Rr=[[1,0],[0,1],[-1,0],[0,-1]],Wm=(n,e)=>n+e*31,qm=n=>Math.round(n/ki),oh=(n,e)=>n.clone().sub(e).setY(0),UE=(n,e,t)=>Math.hypot(n.x-e,n.z-t),ca=class{constructor(e=0){this.index=e,this.theme=Math.floor(e/5);let t=this.variant=e%5,i=(e+3471)*137,s=()=>(i=Math.imul(i,1664525)+1013904223>>>0)/4294967296;this.tiles=new Map,this.blocks=[],this.rocks=[],this.edges=[],this.pits=[],this.goals=[],this.taken=0,this.battling=!0,this.houses=[];let r=(o,a)=>this.tiles.set(Wm(o,a),{x:o,z:a,X:o*ki,Z:a*ki,r:s()});for(let o=-1;o<=1;o++)for(let a=-1;a<=1;a++)(!o||!a||s()>.64)&&r(o,a);for(let o=2;o<=4;o++)for(let[a,l]of Rr)r(o*a,o*l);for(let o=0;o<2;o++){let a=(o?-1:1)*(3+(s()<.4?1:0)),l=(o?1:-1)*(2+Math.floor(s()*3));e%2&&(l=-l);for(let c=0;c<=Math.abs(l);c++)r(a,c*Math.sign(l));if(e%3)for(let c=0;c<=Math.abs(a);c++)r(c*Math.sign(a),l);this.goals.push({x:a*ki,z:l*ki,pos:new R(a*ki,0,l*ki),done:!1})}for(let o=0;o<2;o++)for(let{x:a,z:l}of[...this.tiles.values()])for(let[c,h]of Rr){let u=a+c,f=l+h;Math.max(Math.abs(u),Math.abs(f))>4||Math.min(Math.abs(u),Math.abs(f))===0||Math.abs(u)+Math.abs(f)<=2||this.tile(u,f)||s()<[.24,.09,.38,.16,.29][this.variant]&&r(u,f)}for(let o of this.tiles.values()){let{x:a,z:l,X:c,Z:h}=o;for(let[f,d]of Rr)this.tile(a+f,l+d)||this.edges.push([c+9*f,h+9*d,f,d]);let u=this.goals.some(f=>f.x===c&&f.z===h);if(!u&&a===0&&l!==0&&(Math.abs(l)===1||o.r<.74)){let f=l+e&1?1:-1,d=o.pit={x:c+5.23*f,z:h-.31+t*.2,w:3.85+.29*t,d:4.15+e%3*.84};this.pits.push(d);for(let[g,_]of Rr)this.edges.push([d.x-d.w*.5*g,d.z-d.d*.5*_,g,_,(g?d.d:d.w)*.5]);this.block("crate",c-f*6.2,h+4.2,1.3,1.42,1.3)}else if(Math.abs(a)===1&&!l)this.room(c,h,Math.sign(a));else if(!u&&Math.abs(l)+Math.abs(a)>1&&s()<.32)this.room(c,h,s()>.5?1:-1);else if(!u&&(a||l)){let f=s()<.5?1:-1;this.block("column",c+f*5.7,h+5.9,1.8,5+s()*12,1.8),s()<.52&&this.block("crate",c-f*5.8,h-4.9,1.52,1.47,1.4),s()<.41&&this.block("crate",c-f*4.2,h-4.9,1.5,1.09,1.4)}for(let f of[-1,1])this.rocks.push(Cr(new R(c+f*(5.2+s()*2),0,h+f*(2.5+s()*1.7)),this.rocks.length))}for(let o of[-1,1])this.block("crate",o*7.7,1.4,1.3,1.33,1.35),this.block("console",o*7.4,-3.6,1.95,1.09,.86);this.rocks=this.rocks.filter(o=>this.on(o.pos)&&!this.blocks.some(a=>a.box.clone().expandByScalar(.35).containsPoint(o.pos))),this.nav=new Map}tile(e,t){return Math.max(Math.abs(e),Math.abs(t))>4?void 0:this.tiles.get(Wm(e,t))}on(e){let t=this.tile(qm(e.x),qm(e.z)),i=t?.pit;if(!(i&&Math.abs(i.x-e.x)<i.w/2&&Math.abs(i.z-e.z)<i.d/2))return t}block(e,t,i,s,r,o){let a=new R(t,r/2,i),l=new gn().setFromCenterAndSize(a,new R(s,r,o)),c={kind:e,pos:a,box:l,x:t,z:i,w:s,d:o,h:r,hard:e==="wall"||e==="column"};return this.blocks.push(c),c}room(e,t,i){this.houses.push({x:e,z:t,k:i});for(let s of[-1,1]){this.block("wall",e,t+4.1*s,10,4.9,.45);for(let r of[-1,1])this.block("wall",e+s*4.8,t+r*2.7,.45,4.9,2.77);this.block("door",e+s*4.8,t,.29,3.55,2.68),this.block("console",e+2.55*s,t-2.95,2.4,1.18,.97),this.block("crate",e+2*s,t+2.77,1.39,1.47,1.38)}this.block("table",e,t+1.88,2.38,.98,1.26)}rim(e,t){let i=this.on(e),s=1e8,r=0,o=0,a=0,l=0;for(let c=0;c<this.edges.length;c++){let[h,u,f,d,g=9]=this.edges[c];if(Math.abs(e.x-h)>9+Math.sqrt(s)||Math.abs(e.z-u)>9+Math.sqrt(s))continue;let _=e.x-h,m=e.z-u;f||(_-=Math.max(-g,Math.min(g,_))),d||(m-=Math.max(-g,Math.min(g,m)));let p=_*_+m*m;p<s&&(s=p,r=_,o=m,a=f,l=d)}return t&&(s<1e-8?t.set(a,0,l):t.set(r,0,o).normalize().multiplyScalar(i?-1:1)),Math.sqrt(s)*(i?1:-1)}collide(e){if(e.fall)return;let t=e.pos;for(let i of this.blocks){if(i.broken||t.y>=i.h||Math.abs(t.x-i.x)>6||Math.abs(t.z-i.z)>6)continue;let s=i.w/2+.385-Math.abs(t.x-i.x),r=i.d/2+.385-Math.abs(t.z-i.z);s<=0||r<=0||(s<r?t.x+=s*(t.x<i.x?-1:1):t.z+=r*(t.z<i.z?-1:1))}}cast(e,t,i=0){let s=new wr(e,t.clone().sub(e).normalize()),r=new R,o=new gn,a=t.distanceToSquared(e),l=null;for(let c of this.blocks){if(c.broken||Math.abs(c.x-e.x)>Math.abs(t.x-e.x)+6||Math.abs(c.z-e.z)>Math.abs(t.z-e.z)+6)continue;let h=i?o.copy(c.box).expandByScalar(i):c.box;if(!s.intersectBox(h,r))continue;let u=e.distanceToSquared(r);u>a||(a=u,l={o:c,hit:r.clone()})}return l}cargo(e,t){let i,s=1/0;for(let r of this.blocks){if(r.kind!=="crate"||r.broken)continue;let o=oh(r.pos,e.pos),a=o.length();if(a>5.5)continue;let l=(o.x*Math.sin(t)+o.z*Math.cos(t))/Math.max(.01,a);l<.57||a-2*l>=s||this.cast(e.pos.clone().setY(1.37),r.pos)?.o!==r||(i=r,s=a-2*l)}return i}lift(e,t){t.broken=!0;let i=Cr(t.pos.clone(),0);return i.crate=t,i.radius=t.h*.47,i.pos.copy(t.pos),i.mass=2.3,e.rocks.push(i),e.emit("liftbox",e.p,i),i}destroy(e,t,i,s){!t||t.broken||t.hard||(t.broken=!0,e.emit("slice",s,t,i),t.kind==="door"&&s===e.p&&e.note("\u0428\u043B\u044E\u0437 \u043E\u0442\u043A\u0440\u044B\u0442"))}cut(e,t,i,s){for(let r of i){let o=this.cast(r.start,r.end,.063);o&&(o.o.hard?s.wall||(e.emit("scorch",t,null,o.hit),s.wall=!0):this.destroy(e,o.o,o.hit,t))}}route(e,t){let i=this.on(e),s=this.on(t);if(!i||!s||i===s)return t;let r=this.nav.get(s);if(!r){r=new Map([[s,s]]);let a=[s];for(let l of a)for(let[c,h]of Rr){let u=this.tile(l.x+c,l.z+h);u&&!r.has(u)&&(r.set(u,l),a.push(u))}this.nav.set(s,r)}let o=r.get(i);return o?new R(o.X,0,o.Z):t}guide(e,t,i,s){if(t.busy||t.opening||t.guard||e.intro>0||t.suspended)return s;let r=t.pos,o=UE(r,i.x,i.z),a=t.mark===e.p&&t.ally;if(a&&o<3.6)return s.setScalar(0);let l=o>10?this.route(r,i):i,c=r.clone().setY(.75),h=oh(l,r).normalize(),u=this.cast(c,c.clone().addScaledVector(h,Math.min(2.5,o)),.32);if(u&&!u.o.hard)return t.navYaw=Math.atan2(h.x,h.z),t.st>=9&&Math.abs(Math.sin((t.navYaw-t.yaw)/2))<.32&&e.strike(t,0),s.setScalar(0);if(u){let f=u.o,d=r.x-f.x,g=r.z-f.z;Math.abs(d)-f.w/2>Math.abs(g)-f.d/2?l=new R(f.x+Math.sign(d)*(f.w/2+.94),0,f.z+(f.d/2+1.26)*(Math.sign(l.z-f.z)||Math.sign(g)||1)):l=new R(f.x+(f.w/2+1.26)*(Math.sign(l.x-f.x)||Math.sign(d)||1),0,f.z+Math.sign(g)*(f.d/2+.94))}if(o>5||u||a){let f=oh(l,r);t.navYaw=Math.atan2(f.x,f.z),s.copy(f).normalize().multiplyScalar(o>9?5.84:3.72)}return s}};var Lr=19,ah=.095,Pr=.345,lh=15,Ym=n=>Math.max(0,Math.min(n,1)),NE=(n,e)=>(e+Math.sqrt(e*e+2*Lr*Math.max(0,n)))/Lr;function ch(n,e=!1,t={}){let s=(t.axisZ??+!!t.w)>.38&&(t.stride??1)>.25&&(e||n.en>=5);s&&!e&&(n.en-=5,n.regen=.68),n.air=e?12.85:s?9.35:6.9,n.spin=0,n.flip=e||s,n.leap={age:0,powered:e||s,held:!e,power:e?1:s?.23:0,turn:s,heading:n.yaw,cut:!1,boost:e,vault:s,eta:2*n.air/Lr}}function Zm(n,e,t){let i=n.p,s=i.leap;if(!s)return;if((i.stun||i.force||!i.alive)&&(s.cut=s.held=!1,!i.alive)){i.flip=!1,i.leap=null;return}s.age+=t;let r=s.vault?24:31;(!e.jump||i.atk||i.cast>.12||i.guard)&&(s.held=!1);let o=Math.max(0,Math.min(s.age,ah+Pr)-Math.max(ah,s.age-t));s.held&&o>0&&(!s.powered&&i.en<lh||i.en<lh*o/Pr?(s.held=!1,n.note("\u041C\u0430\u043B\u043E \u044D\u043D\u0435\u0440\u0433\u0438\u0438 \u0434\u043B\u044F \u0432\u0437\u043B\u0451\u0442\u0430")):(s.powered||(s.powered=!0,n.emit("launch",i)),!s.turn&&(e.axisZ??+!!e.w)>.4&&(e.stride??1)>.25&&(i.flip=s.turn=!0,s.heading=i.yaw,i.spin=0),s.power=Ym(s.power+o/Pr),i.air+=r*o,i.en=Math.max(0,i.en-lh*o/Pr),i.regen=.68));let a=s.held?Math.max(0,ah+Pr-s.age):0;s.eta=a+NE(i.pos.y+i.air*a+.5*(r-Lr)*a*a,i.air+(r-Lr)*a),i.flip&&(i.spin=Ym(i.spin+(1-i.spin)*t/Math.max(t,s.eta-.222)),i.spin>=.9999&&(i.spin=1,i.flip=!1)),(e.block||i.stun)&&(s.cut=!1),s.cut&&(!s.powered&&!s.held||s.eta<=.217)&&!i.flip&&(s.cut=!1,n.buffer={a:"attack",k:{w:!0},dive:s.powered,left:.146})}function Jm(n,e,t={}){let i=n.p,s=i.leap;if(!s?.powered||i.stun||i.force)return;let r=n.target;if(s.turn){let a=i.pos.clone().set(Math.sin(s.heading),0,Math.cos(s.heading)),c=e.lengthSq()>.1?Math.max(5.85,e.length()):s.age<.42?5.7:Math.max(0,5.7-(s.age-.42)*12),h=t,u=h.axisX??+!!h.d-+!!h.a;if((h.s||(h.axisZ??0)<-.35)&&(c=-2.3),n.locked&&r?.alive){let f=r.pos.clone().sub(i.pos).setY(0),d=f.dot(a);if(f.clone().addScaledVector(a,-d).length()<1.6)if(s.cut){let _=d>=.9?1:-1;c=Math.max(-4,Math.min(7,(d-_*1.52)/Math.max(.15,s.eta-.09)))}else d<0&&(c=Math.min(c,Math.max(0,(d+2.18)*5)))}e.copy(a).multiplyScalar(c),e.x-=u*a.z*2.85,e.z+=u*a.x*2.85}let o=cn(i.pos,n.field);if(!n.field&&o<4&&o>0){let a=i.pos.clone().setY(0).normalize(),l=Math.max(0,(o-.67)/Math.max(.19,Math.min(.4,s.eta+.1)));e.addScaledVector(a,-Math.max(0,e.dot(a)-l))}}var hh=n=>n.combo===3||n.finish?.79:.697,$m=n=>[.758,.916,1.235][n]??1;var Km=n=>Math.atan2(Math.sin(n),Math.cos(n)),DE=(n,e,t)=>Math.max(e,Math.min(n,t)),OE=(n,e)=>Math.atan2(e.x-n.x,e.z-n.z);function BE(n){return[1,-1,0][n.shoulder??0]}function jm(n,e){if(!n.locked||!n.target?.alive)return;let t=OE(n.p.pos,n.target.pos);if(n.orbitHold=Math.max(0,(n.orbitHold||0)-e),!n.orbitHold){let s=Math.sign(n.offset||zi(n.s));n.offset+=(s*Math.abs(zi(n.s))-n.offset)*(1-Math.exp(-e*5.2))}if(n.p.leap?.turn&&n.p.flip&&n.p.spin<.42)return;let i=Km(t+n.offset-n.view);n.view=Km(n.view+DE(i*(1-Math.exp(-e*23)),-e*(n.p.leap?.turn?5.5:6.6),e*(n.p.leap?.turn?5.5:6.6)))}function zi(n){return .34*BE(n)||.56}var zn=Math.PI,yn=n=>Math.min(1,Math.max(0,n)),ha=n=>yn(n)**2*(3-2*yn(n)),uh=new R(0,1,0),ua=[[[-.377,1.58,.294,-1.69,.99,-.67],[-.263,1.54,.48,-1.31,.55,-.33],[-.06,1.337,.76,.048,-.07,.26],[.264,1.07,.43,1.58,-.54,.72],[.17,1.035,.414,1.39,-.27,.53]],[[.264,1.49,.33,1.8,.74,.72],[.22,1.4,.51,1.33,.36,.33],[-.028,1.235,.76,.025,.1,-.05],[-.39,1.049,.32,-1.63,-.26,-.78],[-.31,1.06,.29,-1.73,.14,-.61]],[[-.12,1.947,.24,-.34,1.92,-.38],[-.09,1.851,.49,-.13,1.55,-.15],[-.043,1.46,.795,.039,-.1,.22],[.024,.985,.48,.28,-.83,.41],[-.08,.973,.45,-.08,-.46,.28]],[[-.372,1.03,.22,-1.96,-.48,-.78],[-.31,1.047,.445,-1.36,-.44,-.38],[-.076,1.25,.78,.038,.076,.23],[.275,1.572,.33,1.63,.69,.74],[.172,1.46,.43,1.8,1.02,.58]]],FE=[[ua[0][0],ua[0][1],[-.015,1.392,.703,.008,-.15,.22],[.288,1.047,.424,1.63,-.52,.72],[.17,.97,.439,1.54,.34,.54]],[[.13,1.346,.418,1.84,1.21,.56],[.205,1.32,.481,1.34,.66,.29],[-.05,1.151,.714,.043,.206,-.078],ua[1][3],[-.31,1.06,.29,-1.48,.29,-.61]],[[-.083,1.89,.216,-.39,1.94,-.38],[-.012,1.802,.47,-.28,1.56,-.11],[.02,1.451,.726,-.065,-.079,.21],[.06,1.038,.52,.028,-.81,.41],[-.08,.973,.45,-.22,-.46,.28]],[[-.374,1.056,.26,-1.87,-.47,-.72],[-.31,1.047,.445,-1.36,-.31,-.38],[-.108,1.06,.68,.01,.45,.18],[.15,1.265,.424,1.7,1.36,.62],[.095,1.311,.439,1.43,1.31,.45]]],kE=[[-.252,1.095,.424,-.87,.46,-.29],[-.059,1.238,.483,-.54,.87,-.106],[-.178,1.388,.418,-.94,1.18,-.34]],zE=[-.096,1.246,.503,-1.49,.33,-.12],Qm=[[-.32,1.132,.465,-.47,.45,-.29],[-.256,1.236,.514,-.49,.79,-.274],[-.333,1.39,.437,-.71,1.11,-.37]],fh=[[.404,1.015,.15,1.91,-.44,-.29],[.367,1.091,.337,1.034,.51,-.274],[.376,1.162,.289,1.16,.65,-.37]];function da(n,e,t=0){let i=(e<0?Qm:fh)[n.stance??1],s=e<0?[-.236,1.22,.541,1.11,.932,.15]:[.228,1.13,.436,-1.13,.937,.15],r=i.map((l,c)=>l+(s[c]-l)*t),o=n.atk?Math.sin(zn*yn(n.atk.u))**2:0,a=[e*.434,1.074,.167,e*1.72,.22,i[5]];return fa(n,r.map((l,c)=>l+(a[c]-l)*o),0,0,0,e)}var eg=n=>n.weapon.type===1?.146:.116,tg=(n,e)=>n.weapon.type===1?zE:n.weapon.type===2?Qm[e??1]:kE[e??1],ci=[0,.202,.303,.471,.672,.804,1];function VE(n,e){let t=Math.max(1,ci.findIndex(h=>h>=e)),i=t-1,s=ci[t]-ci[i],r=yn((e-ci[i])/s),o=n[i],a=n[t],l=n[Math.max(0,i-1)],c=n[Math.min(t+1,6)];return o.map((h,u)=>{let f=i===0?0:(a[u]-l[u])*s/(ci[t]-ci[i-1]),d=t===6?0:(c[u]-h)*s/(ci[t+1]-ci[i]);return h+(a[u]-h)*ha(r)+r*(1-r)*((1-r)*f-r*d)})}function HE(n){return n.offhand?1:-1}function ng(n){return!n.lost&&n.weapon.type!==2&&n.lit&&!n.thrown&&(n.weapon.type===1||(n.atk?n.atk.stance!==0:n.stance!==0||n.guard))}function fa(n,e,t,i,s,r=-1){let[o,a,l,c,h,u]=e,f=new R(o,a,l),d=new R(Math.sin(c)*Math.cos(h),Math.sin(h),Math.cos(c)*Math.cos(h));return{hand:f,blade:d,twist:new Is(i,u,s),drop:t,side:r}}var GE=[[-.126,1.19,.534,1.27,1.035,.16],[.076,1.285,.516,-1.23,.956,-.32],[-.274,1.797,.41,1.48,.13,.14],[-.224,1.09,.568,1.34,.235,.215]],dh=[-.118,1.344,.518,1.38,.41,.19];function pa(n,e,t){if(n.bind=Math.max(0,(n.bind||0)-t),!n.guard&&!n.coverPose)return;let i=dh,s=13;if(n.guard&&!n.bind)for(let a of e){if(!a.alive||!a.atk||a.atk.u>.62||a.atk.rebound!=null)continue;let l=a.pos.distanceToSquared(n.pos);l<s&&(s=l,i=GE[a.atk.kind])}if(n.bind)return;let r=n.coverPose??=dh.slice(),o=1-Math.exp(-t*(n.guard?25:14));for(let a=0;a<6;a++)r[a]+=(i[a]-r[a])*o}function Ur(n,e=0){let t=tg(n,n.stance),i=n.weapon.type===2?[-.236,1.22,.541,1.11,.932,.15]:n.coverPose||dh,s=fa(n,t.map((r,o)=>r+(i[o]-r)*e),.105*e+.045*n.run,.066+.081*e,.013);if(n.bind&&e){let r=e*Math.sin(zn*(n.bind/.245)**2);s.hand.z-=.105*r,s.hand.y-=.036*r,s.blade.z-=.19*r,s.blade.normalize(),s.twist.x-=.081*r,s.drop+=.04*r}return n.lost===-1&&(s.side=1,s.hand.x*=-1,s.blade.x*=-1,s.twist.y*=-1),s}function Nr(n,e,t=ng(n)){let{hand:i,blade:s,twist:r,side:o}=e,a=new R(o*.231,.468,0).applyEuler(r);a.y+=1;let l=.642,c=i.clone();if(i.sub(a).clampLength(0,l).add(a),t){let h=new R(-o*.231,.468,0).applyEuler(r);if(h.y+=1,h.addScaledVector(s,eg(n)),i.distanceToSquared(h)<=l*l)return e;if(i.copy(c).sub(h).clampLength(0,l).add(h),i.distanceToSquared(a)>l*l){let u=a.clone().lerp(h,.5),f=h.sub(a),d=Math.sqrt(l*l-f.lengthSq()*.25);i.copy(c).sub(u).projectOnPlane(f.normalize()).clampLength(0,d).add(u)}}return e}function ma(n){let e=n.atk;if(!e)return null;let t=Math.min(1,e.u),i=e.offhand&&n.weapon.type===2&&!n.lost?fh[e.stance??1].map((h,u)=>[0,3,5].includes(u)?-h:h):tg(n,e.stance),s=VE([i,...(n.weapon.type===2?FE:ua)[e.kind],i],t),r=Math.sin(zn*ha(t)),o=e.low?Math.sin(zn*t)**2:0;o&&(s[1]-=.17*o,s[4]-=.37*o);let a=.066+r*.22-.089*Math.sin(zn*yn(t/.39))+.23*o;if(e.offhand&&(s[0]*=-1,s[3]*=-1,s[5]*=-1),n.weapon.type===1){let h=Math.sin(zn*t)**2;s[0]-=.255*h,s[3]+=.24*h,s[4]*=1-.19*h}let l=fa(n,s,.113*r+.045*n.run+.097*o,a,-.08*r*Math.cos(t*zn),HE(e)),c=(h,u)=>{l.hand.lerp(h.hand,u);let f=l.blade,d=f.clone().cross(h.blade);d.lengthSq()<1e-8&&d.set(0,1,0),f.applyAxisAngle(d.normalize(),u*f.angleTo(h.blade));for(let g of["x","y","z"])l.twist[g]+=(h.twist[g]-l.twist[g])*u;l.drop+=(h.drop-l.drop)*u};if(e.from&&t<.234&&c(e.from,1-ha(t/.234)),e.rebound!=null){let h=yn(e.bounce/.205);l.hand.z-=.122*Math.sin(zn*h),l.blade.y+=.38*Math.sin(zn*h),l.blade.normalize();let u=e.offhand&&n.weapon.type===2&&!n.lost?fa(n,fh[e.stance??1],.045*n.run,.066,.013,1):Ur(n);c(u,ha(h))}return Nr(n,l)}function Ir(n,e){return e.multiply(n.scale).applyAxisAngle(uh,n.yaw).add(n.pos)}function mh(n){if(!n.lit||n.thrown)return[];let e=ma(n);if(!e&&n.guard&&(e=Nr(n,Ur(n,1))),!e)return[];let t=e.hand.clone();t.y-=e.drop;let i=r=>Ir(n,t.clone().addScaledVector(e.blade,r)),s=[new Ft(i(.235),i(.235+n.weapon.size))];if(n.weapon.type===2&&n.guard&&!n.atk&&!n.lost){let r=da(n,1,1);r.hand.y-=e.drop;let o=a=>Ir(n,r.hand.clone().addScaledVector(r.blade,a));s.push(new Ft(o(.235),o(.235+n.weapon.size)))}return n.weapon.type===1&&s.push(new Ft(i(-.33),i(-.33-n.weapon.size))),s}function WE(n,e,t){let i=e.clone().sub(n),s=Math.min(.324*1.993,i.length());i.normalize(),e.copy(n).addScaledVector(i,s);let r=new R(t*.51,-1,-.47);return r.addScaledVector(i,-r.dot(i)).normalize(),n.clone().lerp(e,.5).addScaledVector(r,Math.sqrt(Math.max(1e-4,.324**2-s*s/4)))}function qE(n){let e=ma(n)||Nr(n,Ur(n,n.guard?1:0)),t=[];for(let i of[-1,1]){if(n.lost===i||n.lost===2)continue;let s=new R(i*.231,.468,0).applyEuler(e.twist);s.y+=1;let r;i===e.side?r=e.hand.clone():n.weapon.type===2?r=da(n,i,+n.guard).hand:ng(n)&&!n.cast&&!n.stun?r=e.hand.clone().addScaledVector(e.blade,-eg(n)):r=new R(i*.343,1.01,.204),i===1&&n.cast>.054&&n.gesture!=="throw"&&r.set(.23,1.5,.78),n.stun&&!n.atk&&r.lerp(new R(i*.528,1.18,.038),yn(n.stun*3)*.79);let o=WE(s,r,i);for(let a of[s,o,r])a.y-=e.drop,Ir(n,a);t.push([new Ft(o,r),.073,"forearm",i],[new Ft(s,o),.087,"arm",i])}return t}function ph(n,e){let t=n.delta(new R),i=e.delta(new R),s=n.start.clone().sub(e.start),r=t.dot(t),o=t.dot(i),a=i.dot(i),l=t.dot(s),c=i.dot(s),h=r*a-o*o,u=h>1e-10?yn((o*c-a*l)/h):0,f=yn((o*u+c)/Math.max(a,1e-10));u=yn((o*f-l)/Math.max(r,1e-10));let d=n.at(u,new R),g=e.at(f,new R);return{point:d,d:d.distanceTo(g)}}function ig(n,e){let t=n.cloakStyle===1?.96:.33,i=s=>{let r=-.21-(1.4-s)*(.11+n.run*.21);return new Ft(Ir(n,new R(-.254,s,r)),Ir(n,new R(.254,s,r)))};for(let s=t;s<1.46;s+=.18){let r=i(s);for(let o of e){let a=ph(o,r);if(a.d<.103)return a.point}}}function sg(n,e,t,i){let s=e.shield>0,r=e.scale.y,o=e.guard?.11:e.atk?.09:0,a=f=>e.pos.clone().addScaledVector(uh,(f-o)*r),l=s?[[new Ft(a(1),a(1)),1.18]]:[[new Ft(a(1.62),a(1.78)),.14,"head"],...qE(e),[new Ft(a(1.02),a(1.51)),.235,"torso"],...[-1,1].map(f=>{let d=new R(f*.146,0,-.136*f).applyAxisAngle(uh,e.yaw).multiplyScalar(r);return[new Ft(a(.14).add(d),a(.97).addScaledVector(d,.68)),.132,"legs",f]})],h=e.guard||e.atk&&!e.atk.rebound&&e.atk.u>.31&&e.atk.u<.63?mh(e):[],u=.0165*n.weapon.width;for(let f=0;f<t.length;f++){let d=t[f],g=i?.[f],_=g?Math.max(1,Math.min(16,Math.ceil(g.end.distanceTo(d.end)/.046))):1;for(let m=1;m<=_;m++){let p=m===_?d:new Ft(g.start.clone().lerp(d.start,m/_),g.end.clone().lerp(d.end,m/_));for(let E of h){let x=ph(p,E);if(x.d<(e.guard?.155:.064)+u)return{point:x.point,steel:!0}}for(let[E,x,b,P]of l){let A=ph(p,E);if(A.d<x*r+u)return{point:A.point,steel:!1,part:b,side:P}}}}return null}var bt=Math.PI,XE=2*bt,Nt=(n,e=0,t=1)=>Math.max(e,Math.min(t,n)),ze=n=>new R(Math.sin(n),0,Math.cos(n));var Ut=n=>Math.atan2(Math.sin(n),Math.cos(n)),YE=[["\u041A\u0430\u0439\u0440","\u0421\u0442\u0440\u0430\u0436 \u0437\u0430\u043A\u0430\u0442\u0430","\u041F\u043E\u0441\u043B\u0435\u0434\u043D\u0438\u0439 \u0440\u044B\u0446\u0430\u0440\u044C \u0412\u0435\u0441\u043F\u0435\u0440\u0430. \u0412\u043B\u0430\u0434\u0435\u0435\u0442 \u0442\u0435\u0445\u043D\u0438\u043A\u043E\u0439 \u0432\u0441\u0442\u0440\u0435\u0447\u043D\u043E\u0433\u043E \u0443\u0434\u0430\u0440\u0430 \u0438 \u0445\u0440\u0430\u043D\u0438\u0442 \u043E\u0441\u043A\u043E\u043B\u043E\u043A \u0443\u0433\u0430\u0441\u0448\u0435\u0439 \u0437\u0432\u0435\u0437\u0434\u044B.",120,100,100,1],["\u0421\u0430\u0439\u0440\u0430","\u0411\u0443\u0440\u0435\u0432\u0435\u0441\u0442\u043D\u0438\u043A","\u0420\u0430\u0437\u0432\u0435\u0434\u0447\u0438\u0446\u0430 \u043B\u0435\u0434\u044F\u043D\u044B\u0445 \u0432\u0435\u0440\u0448\u0438\u043D. \u0411\u044B\u0441\u0442\u0440\u043E \u0441\u043E\u043A\u0440\u0430\u0449\u0430\u0435\u0442 \u0434\u0438\u0441\u0442\u0430\u043D\u0446\u0438\u044E \u0438 \u0443\u0445\u043E\u0434\u0438\u0442 \u0441 \u043B\u0438\u043D\u0438\u0438 \u0443\u0434\u0430\u0440\u0430.",95,135,105,1.17],["\u041E\u0440\u0435\u043D","\u041F\u0440\u043E\u0432\u043E\u0434\u043D\u0438\u043A","\u0425\u0440\u0430\u043D\u0438\u0442\u0435\u043B\u044C \u0445\u0440\u0430\u043C\u0430. \u0423\u043C\u0435\u0435\u0442 \u0432\u043E\u0441\u0441\u0442\u0430\u043D\u0430\u0432\u043B\u0438\u0432\u0430\u0442\u044C \u044D\u043D\u0435\u0440\u0433\u0438\u044E \u0432 \u0434\u0432\u0438\u0436\u0435\u043D\u0438\u0438.",105,95,150,.96]];var ga={color:"#28dcff",size:1.61,width:1,glow:.85,light:1,hilt:0,metal:0,type:0,fx:0},rg={w:"KeyW",a:"KeyA",s:"KeyS",d:"KeyD",attack:"Mouse0",block:"Mouse2",run:"ShiftLeft",jump:"Space",roll:"ControlLeft",push:"KeyQ",pull:"KeyE",throw:"KeyR",bolt:"KeyF",slow:"KeyZ",toggle:"KeyX",lock:"Tab",rock:"KeyT",shield:"KeyC",dash:"KeyV",boost:"KeyG",style:"KeyH",grip:"KeyB",speech:"KeyY"};var ZE=["\u0411\u044B\u0441\u0442\u0440\u044B\u0439","\u0411\u0430\u043B\u0430\u043D\u0441","\u0421\u0438\u043B\u043E\u0432\u043E\u0439"],gh={push:[18,1.8,"\u0422\u043E\u043B\u0447\u043E\u043A"],pull:[16,1.6,"\u0422\u044F\u0433\u0430"],throw:[23,2.4,"\u0411\u0440\u043E\u0441\u043E\u043A"],bolt:[32,3,"\u041C\u043E\u043B\u043D\u0438\u0438"],slow:[45,9,"\u0412\u0440\u0435\u043C\u044F"],rock:[25,3,"\u0422\u0435\u043B\u0435\u043A\u0438\u043D\u0435\u0437"],shield:[35,7,"\u0429\u0438\u0442"],dash:[20,5,"\u0420\u044B\u0432\u043E\u043A"],boost:[12,1,"\u0412\u0437\u043B\u0451\u0442"],grip:[26,5,"\u0417\u0430\u0445\u0432\u0430\u0442"]},JE=n=>1+Math.floor(n/150),ot=(n,e)=>Math.hypot(n.pos.x-e.pos.x,n.pos.z-e.pos.z),Ve=(n,e)=>Math.atan2(e.pos.x-n.pos.x,e.pos.z-n.pos.z),yh=(n,e)=>n+Math.random()*(e-n),_h=n=>({...ga,color:["#ff3825","#ff267d","#ffa320","#ff2410","#ca4aff","#ff540f"][n],type:[0,2,1,3,1,2][n],hilt:n%3,metal:n%3,fx:n>=3?1:0}),Fs=class{constructor(e,t,i,s){Object.assign(this,{id:e,pos:t,leap:null,sprint:0,opening:0,pendingGuard:0,resting:!1,repulseCD:0,reply:0,riposteCD:0,lost:0,deflectCD:0,escape:0,scale:new R(1,1,1),tapping:0,landing:0,accel:new R,max:i,hp:i,weapon:s,vel:new R,kick:new R,yaw:e<0?bt:0,st:100,stMax:100,en:100,enMax:100,lit:!0,atk:null,combo:0,guard:!1,shield:0,phase:0,step:0,bob:0,flash:0,dead:0,dodge:0,flip:!1,air:0,stun:0,cd:0,blockTime:0,parry:0,chain:0,cast:0,decision:0,think:yh(.6,1),plan:"close",strafe:Math.random()<.5?1:-1,guardCD:0,dash:0,vulnerable:0,punish:0,regen:0,spin:0,thrown:!1,wind:0,run:0,evadeCD:0,charge:0})}get boss(){return this.id>=3}get alive(){return this.hp>0}get busy(){return!!(this.stun||this.dodge||this.atk||this.cast>.12)}get reach(){return this.weapon.size+.94+(this.boss?.29:0)}},ks=class n{constructor(e,t){this.s=e,this.emit=t,this.wave=1,this.count=0,this.t=0,this.clock=0,this.slow=0,this.freeze=0,this.focus=0,this.cd={},this.items=[],this.end=0,this.next=0,this.plunge=null,this.grip=null,this.paused=!1,this.mode=e.mode,this.allies=[],this.field=this.mode===4?new ca(e.region??0):null,this.goal=this.mode===0?1+(e.match??0):1,this.wins=[0,0],this.between=0,this.pressure=0,this.training=e.mode===2,this.locked=!!e.startLock,this.buffer=null,this.score=0,this.intro=.24,this.pitch=.414,this.view=bt,this.offset=zi(e);let i=YE[e.hero],s=Math.min(10,JE(e.xp)-1),r=this.p=new Fs(-1,new R(-.45,0,2.3),i[3]+s*2,{...e.blade});r.st=r.stMax=i[4]+s,r.en=r.enMax=i[5]+s*2,r.speed=i[6],r.scale.setScalar(e.hero===1?.97:1),r.scale.x*=e.hero===1?.91:e.hero===2?1.09:1,this.foes=[],this.spawn(),this.waves=[],r.stance=e.stance??1,this.practice=this.training&&e.practice||0,this.practice===1&&(this.drill={total:0,perfect:0,streak:0,pattern:0}),this.parryWindow=this.drill?[.275,.237,.212,.196][e.diff]:.175,this.rocks=this.field?.rocks||Array.from({length:9},(o,a)=>Cr(ze(a*XE/9+.37).multiplyScalar(5.5+2*(a%2)),a))}get npcs(){return this.actors?this.actors.filter(e=>e!==this.p):this.field?[...this.foes,...this.allies]:this.foes}rivals(e){return this.field?e.ally?this.active:[this.p,...this.allies].filter(t=>t.alive):e===this.p?this.active:[this.p]}deploy(e){let t=Xm[this.s.company??1],i=this.field,s=this.p;this.foes=[],this.allies=[],s.ally=!0;let r=!e;if(r){let l=[5,5.6,6.1,4.35,5.4][i.variant],c=i.variant===2||i.variant===4?-1:1;e=new R(0,0,-l*c),s.pos.set(0,0,l*c),this.view=s.yaw=c>0?bt:0}let o=Math.atan2(s.pos.x-e.x,s.pos.z-e.z),a=ze(o-bt/2);for(let l=0;l<t;l++){let c=(l+i.taken)%3,h=Math.ceil(l/2)*(l%2?1:-1)*2.12,u=r?[0,.046,-.034,.021,-.021][i.variant]*h*h:0,f=_h(c);f.color=["#ff3022","#ff2751","#ff510e"][c];let d=new Fs(c,e.clone().addScaledVector(a,h).addScaledVector(ze(o),u),92+i.taken*9,f);if(d.yaw=o,d.spawnIndex=l,d.ally=!1,d.think+=l*.05,this.foes.push(d),l){let g={..._h(c),color:["#6affae","#53caff","#b89bff"][c]},_=s.pos.clone().setY(0).addScaledVector(a,h).addScaledVector(ze(o),-u);(!i.on(_)||i.rim(_)<.85||i.cast(s.pos.clone().setY(1),_.clone().setY(1)))&&(_=s.pos.clone().setY(0).addScaledVector(a,h*.14));let m=new Fs(c,_,94,g);m.ally=!0,m.spawnIndex=l,m.yaw=o+bt,this.allies.push(m)}}i.eye=s.pos,this.target=this.foes[0],this.locked=!1,this.intro=r?.56:.4,i.battling=!0}front(){let e=this.field;if(!e.battling){let t=e.goals.find(i=>!i.done&&ot(i,this.p)<12);t&&(e.contested=t,this.deploy(t.pos),this.emit("spawn"),this.note("\u041F\u043E\u0434\u043A\u0440\u0435\u043F\u043B\u0435\u043D\u0438\u0435  \xB7  \u0423\u043D\u0438\u0447\u0442\u043E\u0436\u044C\u0442\u0435 \u0433\u0430\u0440\u043D\u0438\u0437\u043E\u043D"))}this.locked&&(!this.target?.alive||ot(this.p,this.target)>16)&&(this.locked=!1);for(let t of this.npcs){if(!t.alive)continue;t.navYaw=null;let i=1/0,s;for(let r of this.rivals(t)){let o=ot(r,t)-(r===t.mark?1.32:0)-(t.spawnIndex===(r.spawnIndex??0)?1.05:0);o<i&&(i=o,s=r)}t.mark=s||this.p}}spawn(){if(this.field){this.deploy();return}let e=this.mode===1?Math.min(3,1+Math.floor(this.wave/2)):1;this.foes=[];for(let t=0;t<e;t++){let i=this.mode===3?3+this.s.boss:this.mode===1?(this.wave+t-1)%3:this.s.opponent,s=(i>=3?245+25*(i-3):[105,90,120][i])*(this.mode===1?.7+.07*this.wave:1),r=this.wave===1?new R(.45,0,-2.3):this.p.pos.clone().setY(0).addScaledVector(ze(this.p.yaw+(t-(e-1)/2)*.95),5.2);r.length()>8&&r.multiplyScalar(-.5);let o=new Fs(i,r,Math.round(s),_h(i));o.yaw=Ve(o,this.p),o.think+=.37+t*.7,o.st=o.stMax=o.boss?165:[128,113,143][i%3],o.scale.setScalar(o.boss?1.19:1),o.scale.x*=i%3===1?.91:i%3===2?1.09:1,this.foes.push(o)}this.target=this.foes[0],this.wave===1&&(this.p.yaw=Ve(this.p,this.target),this.view=this.p.yaw+(this.locked?this.offset:0))}get active(){return this.foes.filter(e=>e.alive)}closest(){return this.active.sort((e,t)=>ot(this.p,e)-ot(this.p,t))[0]}note(e){this.emit("msg",e)}selectTarget(){if(this.locked&&this.target?.alive)return this.target;let e,t=1/0;for(let i of this.active){let r=Math.abs(Ut(Ve(this.p,i)-this.view))*3.1+ot(this.p,i)*.36;r<t&&(t=r,e=i)}return e}move(e){let t=e.axisX??+!!e.d-+!!e.a,i=e.axisZ??+!!e.w-+!!e.s,s=this.locked&&this.target?.alive?Ve(this.p,this.target):this.view;return ze(s).multiplyScalar(i).addScaledVector(ze(s-bt/2),t).normalize()}clearInput(){this.p.leap&&(this.p.leap.cut=!1,this.p.leap.held=!1),this.buffer=null,this.p.pendingGuard=0,this.p.tapping=0,this.p.parry=0,this.p.guard=!1}press(e,t){if(this.end||this.between||!this.p.alive)return;let i=this.p;if(e==="style"){i.stance=this.s.stance=(i.stance+1)%3,this.note(ZE[i.stance]+" \u0441\u0442\u0438\u043B\u044C");return}if(e==="lock"){if(this.grip)return;this.orbitHold=0;let r=this.active,o=r.indexOf(this.target);if(!r.length)return;this.locked?o<r.length-1?(this.target=r[o+1],this.offset=zi(this.s)):(this.locked=!1,this.target=this.selectTarget()):(this.target=this.selectTarget(),this.offset=zi(this.s),this.locked=!0),this.emit("lock",i),this.note(this.locked?"\u0426\u0435\u043B\u044C \u0437\u0430\u0445\u0432\u0430\u0447\u0435\u043D\u0430":"\u0421\u0432\u043E\u0431\u043E\u0434\u043D\u044B\u0439 \u043E\u0431\u0437\u043E\u0440");return}if(e==="attack"&&i.leap&&i.leap.eta>.217&&(i.leap.held||i.leap.powered)){!i.stun&&!i.thrown&&(i.leap.cut=!0);return}if(e==="block"){i.leap&&(i.leap.cut=!1),this.buffer=null,!i.guard&&i.lit&&!i.thrown&&!i.guardCD&&(i.pendingGuard=.2),this.defend(!0);return}if(!["attack","roll","jump","toggle",...Object.keys(gh)].includes(e))return;i.pendingGuard=0;let s={a:e,k:{...t},motion:this.move(t),left:e==="attack"?.205:.145};this.buffer=s,this.consume(t)}defend(e){let t=this.p;(e||t.pendingGuard||t.tapping>0)&&t.atk&&!t.atk.counter&&(t.atk.u<.2||t.atk.u>.62||t.atk.bounce>.092)&&(t.atk=null,t.chain=0);let i=!t.flip&&!t.busy&&!t.thrown&&t.lit&&t.st>.1;t.pendingGuard>0&&i&&(t.pendingGuard=0,t.tapping=this.parryWindow,t.parry=this.parryWindow,t.guardCD=.36),t.guard=!!(i&&(e||t.tapping>0))}consume(e){let t=this.buffer;if(!t||this.end)return;let{a:i,k:s,motion:r}=t,o=this.p,a=this.selectTarget(),l=o.atk,c=this.grip&&(i==="bolt"||i==="throw")&&!this.bolt&&!o.thrown||i==="grip"&&!this.grip&&(!!this.bolt||o.thrown)||i==="bolt"&&o.thrown&&!this.grip||i==="throw"&&!!this.bolt&&!this.grip;if(o.dodge||o.stun||o.cast>.12&&!c||o.flip)return;if(this.grip&&c&&(a=this.grip.f),["grip","throw","bolt"].includes(i)&&+!!this.grip+ +!!this.bolt+ +!!o.thrown>=2){this.buffer=null;return}if(i==="roll"){if(o.evadeCD||o.st<18||o.pos.y>0||l&&l.u>=.22&&l.u<.57&&!(l.bounce>.08))return;this.buffer=null,this.dodge(o,r.length()?r:ze(o.yaw+bt),s.run||!!s.w||!!s.s);return}if(i==="attack"){if(o.thrown||o.st<[12,12,10,14][o.weapon.type]*[.78,1,1.42][o.stance]||l&&(l.u<hh(l)||l.rebound!=null)||e.block&&!o.punish)return;let d=s.a?1:s.d?0:s.w?2:s.s?3:o.chain?o.combo%3:0;l&&l.kind===d&&e.attack&&(d=[1,0,3,2][d]),this.buffer=null,this.strike(o,d,t.dive||!!(o.leap?.powered&&o.air<0)),s.s&&(s.a||s.d)&&!o.atk.dive&&!o.atk.finish&&(o.atk.low=!0,o.atk.heavy=!0,o.atk.kind=s.a?1:0,o.atk.dur*=1.13);return}if(l||i==="jump"&&(o.leap||o.pos.y>0))return;if(i==="boost"&&o.leap){this.buffer=null;return}if(this.buffer=null,i==="toggle"&&!o.thrown){o.lit=!o.lit,this.emit(o.lit?"on":"off",o);return}if(i==="jump"&&!o.pos.y&&o.st>=10&&(ch(o,!1,s),o.st-=10,this.emit("woosh",o)),!(i in gh))return;let[h,u]=gh[i];if(this.cd[i]>0||i==="boost"&&o.pos.y)return;if(o.en<h){this.note("\u041C\u0430\u043B\u043E \u044D\u043D\u0435\u0440\u0433\u0438\u0438");return}if(this.field&&["rock","throw"].includes(i)&&(!a||!this.locked&&Math.abs(Ut(Ve(o,a)-this.view))>1.37||ot(o,a)>13)&&(a={pos:o.pos.clone().addScaledVector(ze(this.view),8),vel:new R}),this.field&&["bolt","grip"].includes(i)&&a&&this.field.cast(o.pos.clone().setY(o.pos.y+1.3),a.pos.clone().setY(a.pos.y+1.15))){this.note("\u0426\u0435\u043B\u044C \u0437\u0430 \u0443\u043A\u0440\u044B\u0442\u0438\u0435\u043C");return}if(!["shield","dash","boost","slow","push","pull"].includes(i)&&(!a||!this.locked&&Math.abs(Ut(Ve(o,a)-this.view))>1.37)){this.note("\u041F\u043E\u0432\u0435\u0440\u043D\u0438\u0442\u0435\u0441\u044C \u043A \u0446\u0435\u043B\u0438");return}if(o.lost&&["grip","rock","bolt"].includes(i)){this.note("\u0417\u0430\u0445\u0432\u0430\u0442 \u0438 \u0440\u0430\u0437\u0440\u044F\u0434 \u0442\u0440\u0435\u0431\u0443\u044E\u0442 \u0441\u0432\u043E\u0431\u043E\u0434\u043D\u043E\u0439 \u0440\u0443\u043A\u0438");return}if(i==="throw"&&!o.lit){this.note("\u0412\u043A\u043B\u044E\u0447\u0438\u0442\u0435 \u043A\u043B\u0438\u043D\u043E\u043A");return}if((i==="bolt"||i==="grip")&&ot(o,a)>9){this.note("\u0426\u0435\u043B\u044C \u0441\u043B\u0438\u0448\u043A\u043E\u043C \u0434\u0430\u043B\u0435\u043A\u043E");return}if(i==="grip"&&(a.suspended||a.shield||a.dodge>.08)){this.note("\u0426\u0435\u043B\u044C \u0443\u043A\u043B\u043E\u043D\u0438\u043B\u0430\u0441\u044C \u0438\u043B\u0438 \u0437\u0430\u043A\u0440\u044B\u0442\u0430 \u0449\u0438\u0442\u043E\u043C");return}let f=i==="rock"&&this.field?.cargo(o,this.view);if(i==="rock"&&!f&&!this.rocks.some(d=>!d.busy&&(!this.field||ot(o,d)<16))){this.note("\u041F\u043E\u0434\u043E\u0439\u0434\u0438\u0442\u0435 \u043A \u043E\u0431\u043B\u043E\u043C\u043A\u0443");return}switch(o.en-=h,o.regen=1.2,this.cd[i]=u,["shield","dash","boost","slow"].includes(i)||(o.gesture=i,o.cast=o.castDuration=i==="bolt"?.55:i==="rock"?.49:.38,o.castYaw=(i==="push"||i==="pull")&&!this.locked||!a?this.view:Ve(o,a),o.guard=!1,o.tapping=0),this.emit(i,o,a),i){case"grip":{this.grip={kind:"grip",f:a,age:0,power:0,resist:a.guard?.66:1},this.target=a,a.atk=null,a.guard=!1,a.force=null,a.stun=.38,a.kick.setScalar(0),a.vel.setScalar(0),this.note("\u0421\u0438\u043B\u043E\u0432\u043E\u0439 \u0437\u0430\u0445\u0432\u0430\u0442");break}case"boost":ch(o,!0,s);break;case"dash":o.dash=2.8,o.kick.addScaledVector(r.length()?r:ze(o.yaw),10);break;case"shield":o.shield=3.5;break;case"slow":this.slow=3.7;break;case"push":case"pull":zm(this,i);break;case"bolt":this.target=a,this.items.push({kind:i,t:0,life:.46,f:a,tick:.07,power:0});break;case"rock":{let d=f?this.field.lift(this,f):this.rocks.filter(g=>!g.busy).sort((g,_)=>ot(o,g)-ot(o,_))[0];Hm(this,d,a);break}case"throw":o.thrown=!0,this.items.push({kind:i,t:0,life:.98,f:a,start:o.pos.clone(),aim:a.pos.clone(),hit:new Set,pos:o.pos.clone()});break}}dodge(e,t,i){e.atk=null,e.guard=!1,e.tapping=0,e.parry=0,e.dodge=e.dur=i?.49:.29,e.roll=i,e.evadeCD=e.dur+.16,e.st-=18,e.evasion=t,e.regen=.45,this.emit("woosh",e)}strike(e,t=0,i=!1){i&&(t=2);let s=e.punish>0,r=e===this.p,o=e.chain?e.combo%3+1:1;r&&!e.lit&&(e.lit=!0,this.emit("on",e)),!r&&e.boss&&e.hp<e.max*.5&&Math.random()<.45&&(t=3);let a=r?.47-(e.weapon.type===2?.05:0)+(t===2?.045:t===3?.092:0):[.98,.75,1.08][e.id%3]*[1.15,1,.91,.84][this.s.diff]*(e.boss?.9:1),l=r&&!this.training&&this.target&&this.target.hp<=23&&ot(e,this.target)<2.35&&this.active.length===1;r&&(a*=$m(e.stance)*[1,.79,.87][o-1],i&&(a=.439),this.pressure=Math.min(6,this.pressure+1)),l&&!i&&(a=.48,t=3);let c=r?this.selectTarget():e.mark||this.p,h=r?this.view:e.navYaw??e.yaw;c&&e.navYaw==null&&(!r||this.locked||this.s.assist!==!1&&ot(e,c)<3.05&&Math.abs(Ut(Ve(e,c)-h))<.61)&&(h=Ve(e,c));let u=e.guard?Nr(e,Ur(e,1)):null;e.guard=!1,e.tapping=0,e.parry=0,e.punish=0;let f=e.lost===-1||!e.lost&&e.weapon.type===2&&o===2;e.lost&&(a*=1.17);let d=e.atk&&e.atk.offhand===f?ma(e):u;if(u&&f&&e.weapon.type===2&&!e.lost){let g=da(e,1,1);d={...u,hand:g.hand,blade:g.blade}}e.atk={u:0,kind:t,stance:e.stance??1,initialView:this.view,dur:s?.34:a,offhand:f,aim:h,from:d,hit:new Set,counter:s,combo:o,finish:l,dive:i,heavy:i||t===3||o===3,bounce:0,rebound:null},e.combo=o,e.chain=a+.34,e.regen=.46,e.st=Math.max(0,e.st-(r?[12,12,10,14][e.weapon.type]*[.78,1,1.42][e.stance]:8))}repel(e,t){e.atk&&(e.atk.rebound=e.atk.u,e.atk.bounce=0),e.kick.addScaledVector(ze(e.yaw),-t),e.chain=0}contacts(e){let t=e.atk;if(!e.alive||!t||t.u<.277||t.u>.692||t.rebound!=null||e.flip)return;let i=mh(e);this.field&&this.field.cut(this,e,i,t);for(let s of this.rivals(e)){if(this.end||!e.atk||t.rebound!=null)break;if(!s.alive||t.hit.has(s)||ot(e,s)>e.reach+1.23)continue;let r=sg(e,s,i,t.prev);if(!r){if(this.s.cuts!==!1&&s.cloakStyle!==2&&!(this.training&&s===this.p)&&!s.shield&&!s.dodge&&!t.hems?.has(s)){let o=ig(s,i);o&&!this.field?.cast(e.pos.clone().setY(e.pos.y+1.23),o)&&((t.hems??=new Set).add(s),this.emit("fabric",s,"cloak",o))}continue}this.field?.cast(e.pos.clone().setY(e.pos.y+1.23),r.point)||(t.hit.add(s),this.resolve(e,s,r))}t.prev=i}resolve(e,t,i){let s=e.atk;if(t.dodge>.06){t===this.p&&this.note("\u0423\u043A\u043B\u043E\u043D\u0435\u043D\u0438\u0435");return}if(t.shield){this.emit("clash",e,t,i.point),this.repel(e,1.35);return}let r=Math.abs(Ut(Ve(t,e)-t.yaw)),o=t.guard&&r<1.6,a=(!this.online||t.bot)&&!this.practice&&!t.opening&&t.lit&&!t.thrown&&!t.busy&&!t.deflectCD&&r<1.08&&!t.lost&&t.st>=22&&!s.counter&&t.pos.y<.03&&this.intro<=0&&(!this.training||t!==this.p),l=this.field&&e!==this.p&&t!==this.p;if(!o&&a&&!l&&(!t.vel.lengthSq()||t.vel.length()<4.5)&&(t.guard=!0,t.tapping=.176,t.decision=.235,t.deflectCD=t===this.p?4.7:[1.33,.79,.64,.49][this.s.diff],o=!0),t===this.p&&this.drill&&!s.judged){s.judged=!0;let d=this.drill;d.total++,o&&t.parry&&!s.counter?(d.perfect++,d.streak++):(d.streak=0,this.note(o?"\u0420\u0430\u043D\u043E  \xB7  \u041E\u0431\u044B\u0447\u043D\u044B\u0439 \u0431\u043B\u043E\u043A":"\u0423\u0434\u0430\u0440 \u043F\u0440\u043E\u043F\u0443\u0449\u0435\u043D"))}if(o&&!s.counter&&(t.bind=.245),(!this.online||t.bot)&&o&&t!==this.p&&!s.counter&&e===this.p&&this.pressure>1.82&&!t.riposteCD&&!t.lost&&t.st>=20&&this.intro<=0&&Math.random()<[.23,.57,.72,.92][this.s.diff]){this.repel(e,4.7),e.stun=.38,e.st=Math.max(0,e.st-12),this.pressure=.24,t.guard=!1,t.escape=0,t.think=.065,t.decision=.12,t.riposteCD=3.1,t.st-=9,t.reply=.92,this.freeze=.055,this.emit("perfect",e,t,i.point),this.note("\u041E\u0442\u0432\u0435\u0442\u043D\u044B\u0439 \u0432\u044B\u043F\u0430\u0434");return}if(o&&t.parry&&!s.counter){this.repel(e,1.85),e.stun=.82,t.punish=.88,t.st=Math.min(t.stMax,t.st+20),this.focus=.48,this.emit("perfect",e,t,i.point),(this.online&&!this.coop?this.other:this).note("\u0418\u0434\u0435\u0430\u043B\u044C\u043D\u043E\u0435 \u043F\u0430\u0440\u0438\u0440\u043E\u0432\u0430\u043D\u0438\u0435");return}if(o&&!s.counter){if(t.st-=(s.heavy||s.stance===2?30:17)*(t===this.p||this.online?1:.64)*(t.weapon.type===3?.67:1)*(t.lost?1.45:1),t.regen=.54,t!==this.p&&(t.escape=.39,t.think=Math.max(t.think,.59),t.strafe*=-1),this.emit("clash",e,t,i.point),t.kick.addScaledVector(ze(Ve(e,t)),1.64),(e===this.p||t===this.p)&&(this.freeze=.027),t.st>0){(t===this.p||this.online)&&(e.opening=(t.blockTime<.34?.565:[.403,.367,.427][e.id%3])+(s.heavy?.078:s.kind===2?.069:s.kind===0?.025:0)-.025*(this.s.diff-1),e.think=Math.max(e.opening+.065,e.think),t.regen=.19),this.repel(e,t===this.p||this.online?1.64:3.1);return}t.st=0,t.stun=.75,t.guard=!1,this.note("\u0417\u0430\u0449\u0438\u0442\u0430 \u043F\u0440\u043E\u0431\u0438\u0442\u0430")}if(i.steel){if((!o||s.counter)&&this.emit("clash",e,t,i.point),l||(this.freeze=.038),s.counter||!t.st||!o&&s.heavy&&!t.atk?.heavy)t.atk=null,t.guard=!1,t.stun=Math.max(.23,t.stun),t.kick.addScaledVector(ze(Ve(e,t)),1.12),s.hit.delete(t);else for(let d of[e,t])this.repel(d,2.1),d.stun=.1;return}let c=e===this.p?(s.counter?45:(s.heavy?30:19)+(s.combo-1)*3)*(e.weapon.type===2?.9:1):[10,15,20,25][this.s.diff]*(e.boss?1.18:1)*(s.heavy?1.33:1);e===this.p&&!s.counter&&(c*=[.77,1,1.43][s.stance]);let h=i.part==="arm"||i.part==="forearm",u=!1,f=this.s.cuts!==!1&&!(this.training&&t===this.p);if(h&&f&&(!this.s.longFight||t.hp<=this.scaled(c))&&(i.part==="arm"&&(t.upperCut??=new Set).add(i.side),t.lost=t.lost&&t.lost!==i.side?2:i.side,t.guard=!1,t.atk=null,t.parry=0,t.st=Math.max(0,t.st-34),this.emit("sever",t,i.side,i.point),u=!0,c=t.lost===2?t.hp:Math.max(c,Math.round(t.max*.38)),t.lost===2?t.lit=!1:(e===this.p||t===this.p)&&this.note(t===this.p?"\u0420\u0430\u043D\u0435\u043D\u0438\u0435 \u0440\u0443\u043A\u0438  \xB7  \u0421\u043C\u0435\u043D\u0430 \u0445\u0432\u0430\u0442\u0430":"\u0420\u0443\u043A\u0430 \u043E\u0442\u0441\u0435\u0447\u0435\u043D\u0430  \xB7  \u0421\u043C\u0435\u043D\u0430 \u0445\u0432\u0430\u0442\u0430")),s.dive&&(c*=1.18),i.part==="head"&&(c*=1.82),i.part==="legs"&&(c*=.78,t.escape=.36),f&&!u){let d=this.scaled(Math.round(c))>=t.hp||!this.s.longFight&&(s.finish||s.counter||s.dive||s.heavy&&!t.boss&&t.hp<=t.max*.52);if(i.part==="head"&&d?(t.headLost=u=!0,c=t.hp,this.emit("decap",t,1,i.point)):i.part==="legs"&&d&&(t.legLost=i.side||1,u=!0,c=t.hp,this.emit("legcut",t,t.legLost,i.point)),i.part==="torso"||i.part==="legs"){let g=Math.cos(r)<0;(!g||!s.hems?.has(t))&&this.emit("fabric",t,g?"cloak":"tunic",i.point)}}t!==this.p&&(t.escape=u?.9:.72),this.damage(e,t,Math.round(c),u?5:s.dive?4.65:s.heavy?3.35:1.55,u?.49:s.heavy?.32:.173,"blade",i.point,u&&!!this.s.longFight),!this.between&&s.counter&&!u&&this.note("\u041A\u043E\u043D\u0442\u0440\u0443\u0434\u0430\u0440"),!this.between&&s.finish&&!t.alive&&this.note("\u0420\u0430\u0437\u044F\u0449\u0438\u0439 \u0432\u0438\u0445\u0440\u044C"),this.freeze=e===this.p||t===this.p?s.heavy?.042:.018:0}scaled(e){return this.s.longFight&&!this.training&&e>0?Math.max(1,Math.round(e*.3)):e}damage(e,t,i,s,r,o,a,l=!1){!t.alive||t.shield||t.dodge>.12||this.between||this.end||this.coop&&!!e.bot==!!t.bot||(this.s.longFight&&(i=l?t.hp:this.scaled(i),(o==="blade"||o==="bolt")&&(r*=.69)),t===this.p&&this.training?t.hp=Math.max(1,t.hp-i):t.hp=Math.max(0,t.hp-i),t.flash=.16,t.boss&&t.atk?.heavy&&t.atk.u>.18&&t.alive||(t.atk=null,t.guard=!1,t.stun=Math.max(r*(t.boss?.65:1),t.stun)),t.kick.addScaledVector(ze(Ve(e,t)),s*(t.boss?.6:1)),o!=="force"&&this.emit("hit",t,e,a),t.alive||(t.dead=.001,t.guard=!1,t.kick.addScaledVector(ze(Ve(e,t)),3.1),t.air=1.5,this.emit("death",t,e),this.defeat(e,t,!1)))}overEdge(e){if(e.fall||this.end||this.between||!e.alive)return;let t=e.ally||e===this.p?this.closest():this.p;if(this.grip&&(this.grip.f===e||e===this.p)&&(this.grip.f.suspended=!1,this.grip=null,this.p.cast=0),rh(e,this.field),this.emit("fall",e,t),this.training&&e===this.p){this.plunge=e,this.between=1.6,this.next=0,this.clearInput(),this.items=[],this.waves=[],this.note("\u041F\u0430\u0434\u0435\u043D\u0438\u0435  \xB7  \u0412\u043E\u0437\u0432\u0440\u0430\u0442 \u043D\u0430 \u0430\u0440\u0435\u043D\u0443");return}this.defeat(t,e,!0)}defeat(e,t,i){if(!(this.field&&t.ally&&t!==this.p)){if(this.field&&this.p.alive&&this.field.battling&&!this.active.length){let s=this.field;if(s.taken++,s.battling=!1,s.contested&&(s.contested.done=!0),s.taken<3){e===this.p&&(this.count++,this.score+=35),this.locked=!1,this.target=null,this.p.hp=Math.min(this.p.max,this.p.hp+52),this.p.en=this.p.enMax,this.note("\u0420\u0443\u0431\u0435\u0436 \u0432\u0437\u044F\u0442  \xB7  \u0418\u0434\u0438\u0442\u0435 \u043A \u0437\u043E\u043B\u043E\u0442\u043E\u043C\u0443 \u043C\u0430\u044F\u043A\u0443");return}}(this.p===t||!this.active.length)&&(this.items=this.items.filter(s=>s.kind!=="bolt"),this.p.cast=0),i&&(this.note(t===this.p?"\u0412\u044B \u0441\u043E\u0440\u0432\u0430\u043B\u0438\u0441\u044C \u0441 \u043A\u0440\u0430\u044F":"\u041F\u0440\u043E\u0442\u0438\u0432\u043D\u0438\u043A \u0441\u0431\u0440\u043E\u0448\u0435\u043D"),(!this.p.alive||!this.active.length&&!this.training&&this.mode!==1&&(!this.field||this.field.taken===3))&&(this.plunge=t)),e===this.p&&(this.count++,this.score+=t.boss?150:35),(this.active.length===0||!this.p.alive)&&(this.mode===0&&++this.wins[this.p.alive?0:1]<this.goal?(this.between=2.2,this.clearInput(),this.grip=null,this.items=[],this.waves=[],this.note((i?this.p.alive?"\u0421\u0431\u0440\u043E\u0441 \u0441 \u0430\u0440\u0435\u043D\u044B":"\u041F\u0430\u0434\u0435\u043D\u0438\u0435 \u0441 \u0430\u0440\u0435\u043D\u044B":this.p.alive?"\u0420\u0430\u0443\u043D\u0434 \u0432\u044B\u0438\u0433\u0440\u0430\u043D":"\u0420\u0430\u0443\u043D\u0434 \u043F\u0440\u043E\u0438\u0433\u0440\u0430\u043D")+"  \xB7  "+this.wins.join(" \u2014 ")),this.emit("finish",t,e)):this.p.alive&&(this.mode===1||this.training)?(this.next=1.65,this.p.chain=0):(this.end=1.9,this.won=this.p.alive,this.emit("finish",t,e)))}}ai(e,t){let i=e.mark||this.p,s=ot(e,i),r=e.id%3,o=this.s.diff,a=[.6,.88,1.17,1.42][o]*(e.boss?1.25:1),l=new R;if(e.think-=t,e.decision-=t,e.charge-=t,!i.alive||e.busy||e.opening||this.intro>0||this.practice===2)return l;if(this.drill){if(s>2.23)return ze(Ve(e,i)).multiplyScalar(Math.min(3.1,.55+(s-2.23)*3));if(s<1.68&&e.pos.length()<8.7)return ze(Ve(e,i)).multiplyScalar(-1.3);if(e.think<=0&&Math.abs(Ut(Ve(e,i)-e.yaw))<.32&&i.pos.y<.24){let f=[0,1,2,3,1,3,2,0];this.strike(e,f[this.drill.pattern++%f.length]),e.atk.dur=[1.54,1.22,1.02,.86][o]*[1,.9,1.06][r],e.think=e.atk.dur+1.42,e.guard=!1,i.st=i.stMax,e.st=e.stMax}return l}if(i===this.p&&!this.training&&this.s.diff>0&&!e.lost&&this.pressure>1.8&&!e.repulseCD&&e.en>=36&&s<3.15&&(e.st<76||cn(e.pos,this.field)<2.98)&&!e.escape)return e.gesture="push",e.castYaw=Ve(e,i),e.cast=e.castDuration=.56,e.guard=!1,e.repulseCD=e.boss?6.8:10.6,e.en-=36,e.regen=.44,this.items.push({kind:"repulse",f:e,life:.27,t:0}),this.note("\u0422\u043E\u043B\u0447\u043E\u043A  \xB7  \u0411\u043B\u043E\u043A \u0438\u043B\u0438 \u0443\u043A\u043B\u043E\u043D\u0435\u043D\u0438\u0435"),l;if(e.reply>0&&e.st>8&&e.think<=0&&s<e.reach+.99)return e.reply=0,this.strike(e,1),e.atk.dur=.63,e.think=1.35,l;if(e.escape>0){if(e.st>19&&!e.evadeCD&&(e.lost||cn(e.pos,this.field)<2.08))return this.dodge(e,ze(e.yaw+e.strafe*1.35),!0),e.escape=0,e.think=.68,l;let f=ze(e.yaw).multiplyScalar(s<3.36?-4.23:-1.45);return f.addScaledVector(ze(e.yaw+bt/2),1.87*e.strafe),!this.field&&e.pos.length()>8.26&&e.pos.dot(f)>0&&f.addScaledVector(e.pos.clone().normalize(),-3.1),f}if(i.atk&&e.read!==i.atk&&i.atk.rebound==null&&i.atk.u>.13&&i.atk.u<.41&&s<i.reach+.76){e.read=i.atk;let f=i.atk.kind===e.lastKind;e.lastKind=i.atk.kind;let d=[.39,.64,.78,.9][o]+(r===2?.07:0)+(f?.1:0);if(e.st>17&&Math.random()<d*(this.field&&i!==this.p?.69:1)&&Math.abs(Ut(Ve(e,i)-e.yaw))<1.33){if(!e.evadeCD&&(e.lost||e.st<36||Math.random()<(r===1?.45:.12)))return this.dodge(e,ze(e.yaw+e.strafe*1.98),!1),e.think=.41,l;e.guard=!0,e.decision=i.atk.dur*.82,e.think=.38}}if(e.decision<=0&&(e.decision=yh(.15,.43),e.guard=!1,Math.random()<.25&&(e.strafe*=-1),e.plan=s>3.32?"close":e.think>.5&&Math.random()<.5?"orbit":"close"),e.guard)return s<1.38?ze(e.yaw).multiplyScalar(-1.32):l;if(e.boss&&e.charge<=0&&s>3&&s<7&&e.think<.4&&(e.charge=4,e.kick.addScaledVector(ze(e.yaw),12),this.emit("dash",e)),s<e.reach+.19&&e.think<=0&&(!i.atk||i.atk.u>.61||i.atk.rebound!=null)&&e.st>=9&&Math.abs(Ut(e.yaw-Ve(e,i)))<.5)return this.strike(e,Math.floor(Math.random()*3)),e.think=e.atk.dur+yh(.46,1.35)/a*(r===1?.68:1),e.decision=.15,l;let c=(r===1?3.5:2.65)*Math.min(1.3,a+.25);e.plan==="orbit"&&s<2.8&&l.addScaledVector(ze(e.yaw+bt/2),1.6*e.strafe);let h=e.think>.39||e.st<30||i.atk&&this.pressure>2?3.5:2.2,u=s-h;return u>.06&&l.addScaledVector(ze(e.yaw),Math.min(c,.36+u*2.15)),u<-.2&&l.addScaledVector(ze(e.yaw),Math.max(-3.92,u*3.1)),l}fighter(e,t,i){if(e.fall)return;if(this.end&&e.alive&&e.pos.y===0){e.vel.setScalar(0),e.kick.setScalar(0),e.run=0,e.dodge=0,e.force=null,e.atk&&(e.atk.u+=t/e.atk.dur,e.atk.u>=1&&(e.atk=null));return}let s=e===this.p,r=new R,o=s?this.target:e.mark||this.p;for(let l of["pendingGuard","opening","repulseCD","reply","riposteCD","escape","deflectCD","landing","tapping","stun","punish","regen","evadeCD","dodge","cast","dash","shield","flash","chain","parry","guardCD"])e[l]=Math.max(0,e[l]-t);if(!e.alive)e.dead+=t,e.vel.multiplyScalar(Math.exp(-t*12));else{if(s){Zm(this,i,t),this.defend(i.block),this.consume(i),e.blockTime=e.guard?e.blockTime+t:0;let u=[12,12,10,14][e.weapon.type]*[.78,1,1.42][e.stance];(!i.attack||e.st>=u+39||e.punish)&&(e.resting=!1);let f=!e.busy&&!e.thrown&&e.lit||e.atk&&e.atk.u>=hh(e.atk)&&e.atk.rebound==null;i.attack&&!e.leap?.cut&&!i.block&&!e.pendingGuard&&(!e.parry||e.punish)&&!this.buffer&&f&&(e.st<u+19&&!e.punish&&(e.resting=!0),e.resting||this.press("attack",i)),r=this.move(i);let d=i.run&&e.st>1&&!e.guard&&!e.busy&&r.lengthSq();d&&e.pos.y===0&&(e.st=Math.max(0,e.st-t*13.5),e.regen=.37),e.sprint+=(+!!d-e.sprint)*(1-Math.exp(-t*13));let g=e.guard?1.84:d?e.leap?.powered?7.46:8.48:i.s?2.78:3.58,_=Math.min(13.45,g*e.speed*(e.dash?1.67:1));if(r.multiplyScalar(_*(i.stride??1)),Jm(this,r,i),o&&i.w&&!d&&!e.leap?.turn&&(this.locked||Math.abs(Ut(Ve(e,o)-this.view))<.45)){let m=ze(Ve(e,o)),p=r.dot(m);p>0&&r.addScaledVector(m,-p*Nt((1.73-ot(e,o))/.49))}}else e.ally&&o===this.p||(r=this.ai(e,t)),this.field&&o&&e.alive&&this.field.guide(this,e,o.pos,r);if(!e.dodge&&!e.stun){let u=s&&!this.locked?this.view:e.navYaw??(o?Ve(e,o):e.yaw),f=s?e.leap?.turn?9.5:25:7;if(e.leap?.turn&&e.flip&&e.spin<.65&&(u=e.leap.heading),e.cast>.12&&(u=e.castYaw??e.yaw),e.atk){if(u=e.atk.aim,s&&!this.locked){let g=Ut(e.atk.aim-e.atk.initialView);u=this.view+g*Nt(1-Math.abs(Ut(this.view-e.atk.initialView))*2)}else s&&o&&(u=Ve(e,o));f=s?e.atk.u<.24?22:11:e.atk.u<.23?14:e.atk.u<.66?.6:6}let d=Ut(u-e.yaw);e.yaw+=Nt(d*(1-Math.exp(-t*(s?68:18))),-f*t,f*t)}if(e.regen||(e.st=Math.min(e.stMax,e.st+t*(e.guard?10:26)),e.en=Math.min(e.enMax,e.en+t*(this.s.hero===2?15:10))),e.stun&&r.set(0,0,0),s&&e.atk&&!e.stun&&r.lengthSq()&&this.pressure>2.65&&r.multiplyScalar(.67),e.atk){let u=e.atk;if(r.multiplyScalar(.57+.36*Nt((u.u-.6)/.31)),u.rebound!=null)u.bounce+=t,u.bounce>=.205&&(e.atk=null);else if(u.u+=t/u.dur,!u.sounded&&u.u>.194&&(u.sounded=!0,this.emit("swing",e)),u.u>=1)e.atk=null;else if(u.u>.13&&u.u<.52&&!e.pos.y){let f=u.counter?.63:u.kind===2?.44:.31,d=o?Math.max(0,ot(e,o)-1.38):1;r.addScaledVector(ze(e.yaw),Math.sin(bt*(u.u-.13)/.39)*Math.min(d*7,f*bt/(.78*u.dur)))}}if(e.dodge){let u=1-e.dodge/e.dur;r.copy(e.evasion).multiplyScalar((e.roll?6.7:7.3)*(.32+.68*Math.sin(bt*u**.77)))}let l=cn(e.pos,this.field);if(!s&&!e.stun&&!e.suspended&&!this.practice&&this.intro<=0&&Bm(e,r,this.field),s&&!e.dodge&&!e.stun&&l<1.12&&e.pos.y===0&&!i.run){let u=e.pos.clone().normalize();this.field?.rim(e.pos,u);let f=r.dot(u);f>0&&r.addScaledVector(u,-f*.64*Nt((1.12-l)/.93))}let c=e.dodge?65:e.leap?.powered?r.lengthSq()?12:18:e.pos.y?4.6:s?r.lengthSq()?29:38:13,h=e.vel.clone();e.vel.lerp(r,1-Math.exp(-t*c)),e.vel.lengthSq()<4e-5&&e.vel.set(0,0,0),e.accel.lerp(e.vel.clone().sub(h).multiplyScalar(1/t),1-Math.exp(-t*14))}Vm(this,e,t),e.pos.addScaledVector(e.vel,t).addScaledVector(e.kick,t),e.kick.multiplyScalar(Math.exp(-(e.force&&(e.pos.y>0||e.force.age<.14)?1.05:6.3)*t));let a=e.pos.y>0;e.air-=t*19,e.pos.y+=e.air*t,e.flip&&!e.leap&&(e.spin+=t/1.09),e.pos.y<=0&&(a&&cn(e.pos,this.field)>=0&&(e.landing=.18,this.emit(e.force?"thump":e.leap?.powered?"touchdown":"land",e),e.force&&(e.force.landed=!0)),e.pos.y=0,e.air=0,e.flip=!1,e.leap=null),this.field?.collide(e),Ar(e,this.field)&&(e.alive?this.overEdge(e):(rh(e,this.field),this.emit("fall",e)))}get bolt(){return this.items.find(e=>e.kind==="bolt")}get channel(){return this.grip||this.bolt}controlGrip(e,t){if(!this.grip)return;let i=this.grip,{f:s}=i,r=this.p,o=s.boss?1.12:2.55;i.age+=e;let a=(9+15*i.power)*e*(this.bolt?.65:1),l=!r.alive||!s.alive||r.stun>0||this.end||r.lost||s.shield;if(l||i.age>.32&&(!t.grip||i.age>=o||r.en<a)){if(this.grip=null,s.suspended=!1,r.cast=0,s.stun=.42,!l){let f=this.locked?Ve(r,s):this.view,d=i.power*i.resist;s.kick.copy(ze(f)).multiplyScalar((8.2+8.9*i.power)*i.resist*(s.boss?.59:1)),s.air=1.5+1.43*d,s.force={age:.146,dir:ze(f),pull:!1,strength:.74+.56*d},this.damage(r,s,Math.round((7+17*d)*(s.boss?.75:1)),0,.51+.17*d,"force"),this.emit("push",r,s)}return}i.power=Nt((i.age-.27)/(s.boss?.63:1.83)),r.cast=.23,r.gesture="grip",r.castDuration=.45,r.castYaw=Ve(r,s),r.regen=.8,r.en=Math.max(0,r.en-a),s.suspended=!0,s.stun=.27;let c=Nt(i.age/.46),h=(s.boss?.69:1.14)*c*c*(3-2*c)+.46*i.power*i.resist+.037*Math.sin(i.age*9);s.air+=(h-s.pos.y)*150*e-s.air*e*19+19*e;let u=r.pos.clone().addScaledVector(ze(this.locked?Ve(r,s):this.view),3.12);s.kick.lerp(u.sub(s.pos).setY(0).multiplyScalar(5).clampLength(0,8),1-Math.exp(-e*12))}projectiles(e,t){for(let i of this.items){i.t+=e;let s=Nt(i.t/i.life),{f:r,kind:o,r:a}=i,l=this.p;if(o==="repulse"){if(r.stun||!r.alive||r.suspended){i.life=0;continue}if(i.t>=i.life&&(this.emit("push",r,l),!l.shield&&!l.dodge&&ot(r,l)<5&&Math.abs(Ut(Ve(r,l)-r.castYaw))<.96)){let c=l.guard&&Math.abs(Ut(Ve(l,r)-l.yaw))<1.38;l.kick.addScaledVector(ze(Ve(r,l)),c?5:12),c?l.st=Math.max(0,l.st-8):(l.atk=null,l.air=3.56,l.stun=.38,l.force={age:.15,dir:ze(Ve(r,l)),strength:.91,pull:!1}),this.pressure=0,this.emit("skid",l)}}else if(o==="bolt"){if(l.stun||!l.alive||l.lost||!r.alive||ot(l,r)>10){i.life=0;continue}let c=(18+23*i.power)*e*(this.grip?.74:1);this.grip||(l.gesture="bolt",l.castDuration=.55),i.t>.35&&!i.released&&(t.bolt&&i.t<1.46&&l.en>=c?(i.power=Nt((i.t-.35)/.97),i.life=i.t+.078,l.en-=c,l.regen=1.05,l.cast=.24,l.castYaw=Ve(l,r)):i.released=!0),i.t>=i.tick&&i.t<i.life&&(i.tick+=.165,(!this.online||r.guard)&&!this.training&&this.intro<=0&&r.st>10&&!r.busy&&!r.lost&&r.lit&&Math.abs(Ut(Ve(r,l)-r.yaw))<1.2&&this.s.diff>0?(i.caught||this.emit("clash",r,l),i.caught=!0,r.st=Math.max(0,r.st-9-5*i.power),r.regen=.62,r.decision=.35,r.guard=!0,this.damage(l,r,1,.56,0,"force"),r.guard=!0):this.damage(l,r,Math.round(8+6*i.power),1+1.1*i.power,.23,"bolt")),r.alive&&i.t>.065&&ot(l,r)<10&&this.emit("arc",l,r)}else if(o==="throw"){Gm(this,i,s),this.field&&i.last&&this.field.cut(this,l,[{start:i.last,end:i.pos}],i),i.last=i.pos.clone();for(let c of this.active)ot(i,c)<1.3&&!i.hit.has(c)&&(i.hit.add(c),this.damage(l,c,24,2.7,.34,"blade"));s>=1&&(l.thrown=!1,this.emit("on",l))}}this.items=this.items.filter(i=>i.t<i.life)}update(e,t){if(this.finished)return;this.p.fall&&Bs(this,this.p,e);for(let o of this.npcs)o.fall&&Bs(this,o,e);if(this.clock+=e,this.pressure=Math.max(0,this.pressure-e*(this.p.atk?.62:1.55)),jm(this,e),this.buffer&&(this.buffer.left-=e,this.buffer.left<=0&&(this.buffer=null)),this.freeze>0){this.freeze-=e;return}if(this.between){if(this.between=Math.max(0,this.between-e),this.between){this.t+=e*.63;for(let o of[this.p,...this.foes])o.alive?o.atk&&(o.atk.u+=e*.6/o.atk.dur,o.atk.u>=1&&(o.atk=null)):this.fighter(o,e*.63,{})}else{let o={wins:this.wins,count:this.count,score:this.score,clock:this.clock,t:this.t,scored:this.scored},a=new n({...this.s,startLock:this.locked},this.emit);a.s=this.s,Object.assign(this,a,o),this.grip=null,this.emit("spawn"),this.emit("on",this.p),this.note(this.training?"\u041D\u043E\u0432\u0430\u044F \u043F\u043E\u043F\u044B\u0442\u043A\u0430":"\u0420\u0430\u0443\u043D\u0434 "+(1+this.wins[0]+this.wins[1]))}return}if(this.intro=Math.max(0,this.intro-e),this.focus=Math.max(0,this.focus-e),this.slow=Math.max(0,this.slow-e),this.end){if(this.end=Math.max(.001,this.end-e),this.end<.01){this.finished=!0,this.emit("result",this.won);return}e*=this.end>.6?.32:.7}let i=this.focus?.21:this.slow?.27:1;this.t+=e;for(let o in this.cd)this.cd[o]=Math.max(0,this.cd[o]-e);!this.end&&!this.grip&&(!this.locked||!this.target?.alive)&&(this.locked&&(this.offset=zi(this.s)),this.target=this.selectTarget()),this.next&&!this.end&&(this.next=Math.max(0,this.next-e),this.next||(this.wave++,this.p.lost=0,this.p.upperCut=null,this.p.lit=!0,this.spawn(),this.p.hp=this.training?this.p.max:Math.min(this.p.max,this.p.hp+28),this.p.en=this.p.enMax,this.intro=.65,this.emit("spawn"),this.note(this.training?"\u041D\u043E\u0432\u0430\u044F \u043F\u043E\u043F\u044B\u0442\u043A\u0430":"\u0412\u043E\u043B\u043D\u0430 "+this.wave))),this.field&&!this.end&&this.front();let s=new Map([this.p,...this.npcs].map(o=>[o,o.pos.clone()]));if(this.controlGrip(e,t),this.fighter(this.p,e,this.end?{}:t),this.between)return;this.end||(la(this,e,t),this.projectiles(e,t));for(let o of this.npcs)this.fighter(o,o.ally?e:e*i,t);if(this.between||this.end)return;let r=[this.p,...this.active,...this.allies.filter(o=>o.alive)];for(let o=0;o<r.length;o++)for(let a=o+1;a<r.length;a++){let l=r[o],c=r[a],h=ot(l,c),u=l.boss||c.boss?1.22:1.08;if(h<u&&Math.abs(l.pos.y-c.pos.y)<1.3){let f=ze(Ve(l,c)),d=u-h;l.pos.addScaledVector(f,-d*.5),c.pos.addScaledVector(f,d*.5);for(let[g,_]of[[l,1],[c,-1]]){let m=g.vel.dot(f)*_;m>0&&g.vel.addScaledVector(f,-_*m)}}}for(let o of r){if(this.field?.collide(o),Ar(o,this.field)&&this.overEdge(o),this.between||this.end)return;if(!o.alive)continue;let l=o.pos.clone().sub(s.get(o)).setY(0).length(),c=o===this.p||o.ally?1:i,h=e*c,u=l/h,f=o.step;o.run+=(Nt(u/2.75)-o.run)*(1-Math.exp(-h*19)),o.step+=l*bt/Nt(.37+.106*u+.21*o.sprint,.42,1.54),o.alive&&!o.pos.y&&!o.dodge&&Math.floor(o.step/bt)!==Math.floor(f/bt)&&u>.52&&this.emit("step",o)}if(!(this.end||this.between)){for(let o of r)o.alive&&pa(o,this.rivals(o),e*(o===this.p?1:i));for(let o of r){if(this.between||this.end)return;this.contacts(o)}this.training&&this.p.hp<=1&&(this.p.hp=this.p.max)}}};var xh=(n,e,t=0)=>Number.isInteger(n)&&n>=0&&n<=e?n:t;function Dr(n){return{format:xh(n?.format,3),long:n?.long===!0,diff:xh(n?.diff,3,1),boss:xh(n?.boss,2)}}function og(n){if(!n.format)return[];let e=n.format===3?[n.boss+3]:n.format===2?[0,1,2]:[0,1];return e.map((t,i)=>{let s=new ks({mode:t<3?0:3,opponent:t,boss:n.boss,hero:0,xp:0,diff:n.diff},()=>{}).foes[0];return s.seat=i+2,s.bot=!0,s.stance=1,s.yaw=0,s.pos.set((i-(e.length-1)/2)*3.95,0,-3.35-(e.length===3&&i===1?1.5:0)),s.think=.45+i*.36,s.boss&&(s.hp=s.max=Math.round(s.hp*1.52)),s})}function ag(n,e,t){n.actors=e,n.coop=!!t.format,n.online=!0,n.rules=t,n.mate=n.coop?e[1-n.p.seat]:null,n.foes=n.coop?e.slice(2):[e[1-n.p.seat]],n.coop&&(n.p.pos.set(n.p.seat?1.96:-1.96,0,3.35),n.p.yaw=Math.PI,n.rivals=i=>i.bot?e.slice(0,2).filter(s=>s.alive):n.active),n.target=n.closest(),n.view=n.p.yaw}function lg(n,e,t){let i=n.slice(0,2).filter(r=>r.alive);if(!i.length)return;let s=[0,0];for(let r of e)if(r.alive){if(r.retarget=(r.retarget||0)-t,!r.mark?.alive||r.retarget<=0&&!r.atk&&!r.stun&&!r.cast){let o=a=>a.pos.distanceTo(r.pos)+s[a.seat]*2.4-(a===r.mark?1.05:0)-(a.atk&&a.pos.distanceTo(r.pos)<3?1.9:0);r.mark=i.reduce((a,l)=>o(a)<=o(l)?a:l),r.retarget=.32+r.seat*.045}s[r.mark.seat]++}}var $E=[["\u0421\u0443\u043C\u0435\u0440\u043A\u0438",13020298,3155241,5518121],["\u041C\u0430\u043B\u0430\u0445\u0438\u0442",7443591,1452334,1459273],["\u041F\u0435\u043F\u0435\u043B",9865597,3486264,10918533],["\u041E\u0431\u0441\u0438\u0434\u0438\u0430\u043D",3423045,1119518,1645349],["\u041A\u0430\u0440\u043C\u0438\u043D",10907741,2957092,6955052],["\u041A\u043E\u0431\u0430\u043B\u044C\u0442",8491174,1580590,2176082],["\u0418\u043D\u0435\u0439",15263191,4608607,12832208],["\u0410\u043C\u0435\u0442\u0438\u0441\u0442",7954817,2301491,4534357],["\u041E\u0445\u0440\u0430",12687459,4532772,10180653],["\u041F\u0435\u043F\u0435\u043B \u0440\u043E\u0437\u044B",11830918,2299176,5381698],["\u041F\u043E\u043B\u043D\u043E\u0447\u044C",4672352,1185058,1643558],["\u0413\u0440\u0430\u043D\u0430\u0442",10233397,1903636,3739163],["\u041C\u043E\u0440\u043E\u0437",15265274,3622229,3495282],["\u0421\u043B\u0430\u043D\u0435\u0446",5661296,1448230,2434865],["\u041C\u0435\u0434\u044C",12420179,2496283,5776413],["\u0411\u0438\u0440\u044E\u0437\u0430",5021089,1390910,1060918]],KE=[["\u041B\u0430\u0442\u0443\u043D\u044C",12753249],["\u0421\u0435\u0440\u0435\u0431\u0440\u043E",12766168],["\u041C\u0435\u0434\u044C",12152394],["\u0422\u0451\u043C\u043D\u0430\u044F \u0441\u0442\u0430\u043B\u044C",5858675]],jE=["\u041A\u0430\u043F\u044E\u0448\u043E\u043D","\u041E\u0442\u043A\u0440\u044B\u0442\u043E\u0435 \u043B\u0438\u0446\u043E","\u041C\u0430\u0441\u043A\u0430 \u0441\u0442\u0440\u0430\u0436\u0430"],QE=["\u041E\u0434\u0435\u044F\u043D\u0438\u0435","\u041A\u043E\u0436\u0430\u043D\u044B\u0439 \u0434\u043E\u0441\u043F\u0435\u0445","\u041B\u0430\u0442\u044B \u0445\u0440\u0430\u043D\u0438\u0442\u0435\u043B\u044F"],eb=["\u0414\u043B\u0438\u043D\u043D\u044B\u0439","\u041A\u043E\u0440\u043E\u0442\u043A\u0438\u0439","\u0411\u0435\u0437 \u043F\u043B\u0430\u0449\u0430"];var cg=[["\u0420\u0438\u043D",0,1,0,8,2,2,"#44dcff"],["\u0424\u044D\u0439",1,1,0,6,1,1,"#58ffd1"],["\u0414\u0430\u0439\u0440",2,0,0,5,1,1,"#599aff"],["\u0421\u043E\u043B\u0430\u043D",4,0,1,1,0,1,"#77ff94"],["\u041B\u0438\u0430\u0440\u0430",3,1,1,9,2,2,"#e592ff"],["\u042D\u043D\u0432\u0430\u0440",6,1,0,12,1,1,"#86e4ff"],["\u0422\u0430\u0440\u0438\u0441",2,1,2,5,0,1,"#3b86ff"],["\u042D\u0439\u0440\u0430",7,0,1,15,1,1,"#63ffce"],["\u042D\u0439\u0434\u0435\u043D",4,2,2,6,0,0,"#ffb448"],["\u0412\u0435\u043B\u043E\u0440",8,1,2,14,0,0,"#ffdf76"],["\u041D\u0430\u0438\u043C\u0430",5,0,2,12,1,1,"#57bfff"],["\u0418\u0441\u0430\u0440",10,1,1,1,2,0,"#49ff84"],["\u041A\u0430\u0439\u0440",4,0,1,0,0,0,"#28dcff"],["\u0421\u0430\u0439\u0440\u0430",9,1,0,1,1,1,"#58ffc8"],["\u041E\u0440\u0435\u043D",10,0,2,2,0,0,"#ffcb64"],["\u0410\u0440\u043A\u0441",13,1,0,13,3,2,"#ff3725"],["\u0428\u0430\u044F",12,0,0,4,2,1,"#ff3575"],["\u041D\u043E\u043A\u0441",11,0,1,10,3,2,"#ed4eff"],["\u0412\u0435\u0439\u0440",11,1,1,7,3,1,"#cf64ff"],["\u041D\u0438\u043C\u0430",14,1,0,11,2,1,"#ff2742"],["\u041A\u0435\u0440\u043D",13,2,1,14,3,1,"#ff6227"],["\u0411\u0440\u0430\u043D",13,0,2,11,1,0,"#ff2b25"],["\u0421\u0435\u0432\u0440\u0430",12,1,1,10,1,1,"#ff3363"],["\u0420\u0430\u0432\u0435\u043A",15,2,2,13,2,2,"#ff6921"],["\u0413\u0430\u044D\u0440",15,0,1,3,0,0,"#ff4528"],["\u041D\u0435\u0440\u0438\u0441",14,0,2,9,0,0,"#ee44ff"],["\u0414\u0440\u0435\u0439\u043D",11,1,2,3,1,0,"#ff4332"],["\u041C\u043E\u0440\u0432\u0435\u0439\u043D",11,2,2,3,0,0,"#ff3022"],["\u0412\u0435\u043B\u044C\u0441\u0430",12,0,2,7,1,0,"#ff2279"],["\u0417\u0430\u0440\u0435\u0442",15,1,2,11,2,0,"#ff5528"]];function tb(n){let[,,e,t,i,s,r]=cg[n];return{head:e,armor:t,dye:i,metal:s,cape:r,design:n}}function hg(n){return[0,1,2].map(e=>{let t=n?.[e]?.design,i=tb(Number.isInteger(t)&&cg[t]&&t%3===e?t:12+e);for(let[s,r]of Object.entries({head:jE,armor:QE,cape:eb,dye:$E,metal:KE})){let o=n?.[e]?.[s];Number.isInteger(o)&&o>=0&&o<r.length&&(i[s]=o)}return i})}var vh=Object.keys(rg).filter(n=>n!=="lock"&&n!=="speech"),hi=(n,e,t,i=0)=>Number.isFinite(n)?Nt(n,e,t):i,Vi=(n,e)=>Math.floor(hi(n,0,e));function Mh(n={}){let e=n.blade||{},t=Vi(n.hero,2),i={...ga,type:Vi(e.type,3),hilt:Vi(e.hilt,4),metal:Vi(e.metal,3),fx:Vi(e.fx,2),color:typeof e.color=="string"&&/^#[a-f\d]{6}$/i.test(e.color)?e.color:ga.color,width:hi(e.width,.55,1.85,1),glow:hi(e.glow,0,2,.85),light:hi(e.light,.3,1.8,1)};return{hero:t,blade:i,looks:hg(n.looks),stance:Vi(n.stance,2),cuts:n.cuts!==!1,assist:n.assist!==!1}}var nb="hp st en yaw lit stance dash combo guard shield phase step flash dead dodge flip air stun blockTime parry chain cast vulnerable punish spin thrown run landing lost opening pendingGuard resting sprint dur roll castDuration castYaw gesture suspended bind headLost legLost".split(" "),zs=n=>typeof n=="number"?Math.round(n*1e3)/1e3:n,Gt=n=>n?.toArray().map(zs);function ib(n,e){let t=n.atk,i=n.fall,s=t&&{u:zs(t.u),dur:t.dur,kind:t.kind,combo:t.combo,stance:t.stance,offhand:t.offhand,heavy:t.heavy,low:t.low,dive:t.dive,bounce:t.bounce,rebound:t.rebound,hit:[...t.hit].map(o=>o.seat),counter:t.counter,finish:t.finish,from:t.from&&[Gt(t.from.hand),Gt(t.from.blade),t.from.twist.toArray(),t.from.drop]},r=e?.items.find(o=>o.kind==="throw");return{n:nb.map(o=>zs(n[o])??null),p:Gt(n.pos),v:Gt(n.vel),k:Gt(n.kick),a:Gt(n.accel),e:Gt(n.evasion),s,c:n.coverPose?.map(zs),u:n.upperCut&&[...n.upperCut],j:n.leap&&[n.leap.power,n.leap.eta,n.leap.cut,n.leap.powered,n.leap.turn],f:n.force&&[n.force.age,n.force.strength,n.force.pull],h:i&&[i.age,i.turn,Gt(i.n),Gt(i.entry),i.splash],w:Gt(r?.pos),wt:zs(r?.t),cd:e?.cd,slow:e?.slow,focus:e?.focus,gr:e?.grip?.power,bo:e?.bolt?.power}}var _a=class{constructor(e,t,i){let s=this.rules=Dr(i);this.coop=!!s.format,this.land=t,this.events=[],this.time=0,this.frame=0,this.victor=null,this.side=e.map((r,o)=>{let a=new ks({...r,land:t,mode:0,match:0,diff:s.format?s.diff:1,longFight:+s.long,xp:0,opponent:0,startLock:!0,cuts:e.every(l=>l.cuts)},(l,c,h,u)=>this.event(o,l,c,h,u));return a.online=!0,a.intro=0,a.held={},a.p.seat=o,a.p.id=r.hero,a.p.cloakStyle=r.looks[r.hero].cape,a.p.pos.set(0,0,o?-3.18:3.18),a.view=a.p.yaw=o?0:Math.PI,a.defeat=(l,c)=>{if(this.victor==null){if(!this.coop){this.victor=1-c.seat;return}if(this.bots.every(h=>!h.alive))this.victor=0;else if(this.side.every(h=>!h.p.alive))this.victor=1;else for(let h of this.side)h.target===c&&(h.target=h.closest()),h.p===c&&(h.held={},h.clearInput(),h.slow=0),h.note(c.bot?"\u041F\u0440\u043E\u0442\u0438\u0432\u043D\u0438\u043A \u043F\u043E\u0432\u0435\u0440\u0436\u0435\u043D":h.p===c?"\u041D\u0430\u0431\u043B\u044E\u0434\u0435\u043D\u0438\u0435 \u0437\u0430 \u043D\u0430\u043F\u0430\u0440\u043D\u0438\u043A\u043E\u043C":"\u041D\u0430\u043F\u0430\u0440\u043D\u0438\u043A \u0432\u044B\u0431\u044B\u043B")}},a}),this.bots=og(s),this.actors=[...this.side.map(r=>r.p),...this.bots],this.side.forEach((r,o)=>{ag(r,this.actors,s),r.rocks=this.side[0].rocks,r.other=this.side[1-o]}),!this.coop&&this.side[0].p.weapon.color===this.side[1].p.weapon.color&&(this.side[1].p.weapon.color=this.side[0].p.weapon.color==="#ff3825"?"#28dcff":"#ff3825")}event(e,t,i,s,r){if(t==="msg"){this.events.push([t,e,String(i)]);return}t==="arc"&&this.events.some(o=>o[0]==="arc"&&o[1]===e)||this.events.push([t,i?.seat??e,s?.seat!=null?"p"+s.seat:typeof s=="number"||typeof s=="string"?s:null,r?.isVector3?Gt(r):null])}input(e,t){let i=this.side[e],s=i.held,r={},o=Vi(t.flags,1073741823);for(let a=0;a<vh.length;a++)o&1<<a&&(r[vh[a]]=!0);if(i.p.alive){if(!i.grip&&this.coop){let a=i.foes.find(l=>l.seat===t.target&&l.alive);a&&(i.target=a)}if(Array.isArray(t.stick)&&(r.axisX=hi(t.stick[0],-1,1),r.axisZ=hi(t.stick[1],-1,1),r.stride=hi(t.stick[2],0,1)),i.locked=t.lock!==!1,i.view=hi(t.yaw,-Math.PI,Math.PI,i.view),i.held=r,!r.block&&s.block&&i.defend(!1),this.victor==null)for(let a of vh)r[a]&&!s[a]&&i.press(a,r)}}clear(){for(let e of this.side)e.held={},e.clearInput()}tick(e){let t=this.side,i=this.actors,s=u=>t[u.bot?u.mark?.seat??0:u.seat];if(this.victor!=null){for(let u of i){let f=s(u);u.fall?Bs(f,u,e):u.alive||f.fighter(u,e*.57,{})}this.time+=e*.62;return}if(t.some(u=>u.freeze>0)){for(let u of t)u.freeze=Math.max(0,u.freeze-e);return}this.time+=e;let r=this.frame++%2?[1,0]:[0,1],o=[],a=i.map(u=>u.pos.clone());this.coop&&lg(i,this.bots,e);for(let u of r){let f=t[u],d=t[1-u],g=o[u]=this.coop?e:e*(d.slow>0?.36:f.focus>0?.27:1);f.t=f.clock=this.time,f.pressure=Math.max(0,f.pressure-e*(f.p.atk?.62:1.55));for(let _ of["slow","focus"])f[_]=Math.max(0,f[_]-e);for(let _ in f.cd)f.cd[_]=Math.max(0,f.cd[_]-g);f.buffer&&(f.buffer.left-=g)<=0&&(f.buffer=null),!f.grip&&(!f.target?.alive||!f.locked)&&(f.target=f.selectTarget()),f.controlGrip(g,f.held)}let l=e*(t.some(u=>u.focus>0)?.24:t.some(u=>u.slow>0)?.36:1),c=[...r.map(u=>t[u].p),...this.bots];for(let u of c){let f=s(u);if(u.bot&&(o[u.seat]=l),u.fall?Bs(f,u,e):f.fighter(u,o[u.seat],u.bot?{}:f.held),this.victor!=null)return}for(let u of r){let f=t[u];if(la(f,e,f.held),f.projectiles(o[u],f.held),this.victor!=null)return}let h=c.filter(u=>u.alive);for(let u=0;u<h.length;u++)for(let f=u+1;f<h.length;f++){let d=h[u],g=h[f],_=g.pos.clone().sub(d.pos).setY(0),m=_.length(),p=d.boss||g.boss?1.22:1.08;m<p&&Math.abs(d.pos.y-g.pos.y)<1.3&&(m?_.normalize():_.set(0,0,1),d.pos.addScaledVector(_,-(p-m)*.5),g.pos.addScaledVector(_,(p-m)*.5))}for(let u of h){let f=s(u),d=u.seat;if(Ar(u)){if(f.overEdge(u),this.victor!=null)return;continue}let g=a[d].sub(u.pos).setY(0).length(),_=g/o[d],m=u.step;u.run+=(Nt(_/2.75)-u.run)*(1-Math.exp(-o[d]*19)),u.step+=g*Math.PI/Nt(.37+.106*_+.21*u.sprint,.42,1.54),!u.pos.y&&!u.dodge&&Math.floor(u.step/Math.PI)!==Math.floor(m/Math.PI)&&_>.52&&f.emit("step",u),pa(u,f.rivals(u),o[d])}for(let u of h)if(s(u).contacts(u),this.victor!=null)break}snapshot(){let e=this.side[0].rocks.map(t=>[...Gt(t.pos),...Gt(t.angle),+!!t.busy,+!!t.reset,t.lift?.held?t.owner:-1]);return{type:"tick",time:zs(this.time),fighters:this.actors.map(t=>ib(t,this.side[t.seat])),rocks:e,events:this.events.splice(0),winner:this.victor}}};var ug=(0,gg.readFileSync)((0,_g.join)(__dirname,"Vesper.html")),Br=!process.env.RENDER&&!process.env.PUBLIC_URL,vg=Number(process.env.PORT)||8717,Mg=process.env.VESPER_BIND||"0.0.0.0",sb=()=>Object.entries((0,yg.networkInterfaces)()).flatMap(([n,e])=>e.filter(t=>t.family==="IPv4"&&!t.internal&&!/vpn|tunnel|xray|wsl|vethernet|virtualbox|tailscale|vmware/i.test(n)&&/^(192\.168\.|10\.|172\.(1[6-9]|2\d|3[01])\.)/.test(t.address)).map(t=>t.address)).sort((n,e)=>Number(e.startsWith("192.168"))-Number(n.startsWith("192.168"))),wh=()=>process.env.PUBLIC_URL||process.env.RENDER_EXTERNAL_URL||"http://"+(Mg==="127.0.0.1"?"127.0.0.1":sb()[0]||"127.0.0.1")+":"+vg,Hi=new Map,fg="ABCDEFGHJKLMNPQRSTUVWXYZ23456789",Eh=Date.now(),Ma=(0,mg.createServer)((n,e)=>{e.setHeader("X-Content-Type-Options","nosniff"),e.setHeader("Referrer-Policy","no-referrer"),e.setHeader("X-Frame-Options","DENY"),e.setHeader("Cache-Control","no-store");let t=n.url.split("?")[0];if(n.method!=="GET"&&n.method!=="HEAD"){e.writeHead(405),e.end();return}if(t==="/health"){e.writeHead(200,{"Content-Type":"text/plain"}),e.end("Vesper 2.0");return}if(t==="/favicon.ico"){e.writeHead(204),e.end();return}if(t!=="/"&&t!=="/Vesper.html"){e.writeHead(404),e.end();return}Eh=Date.now(),e.writeHead(200,{"Content-Type":"text/html; charset=utf-8","Content-Length":ug.length}),e.end(ug)});Br&&Ma.on("connection",n=>{let e=n.remoteAddress?.replace(/^::ffff:/,"")||"";e!=="::1"&&!/^(127\.|192\.168\.|10\.|172\.(1[6-9]|2\d|3[01])\.)/.test(e)&&n.destroy()});var Vs=new Ya.default({noServer:!0,maxPayload:4096,perMessageDeflate:!1});Ma.on("upgrade",(n,e,t)=>{let i=!1;try{let s=new URL(n.headers.origin);i=/^https?:$/.test(s.protocol)&&(s.host===n.headers.host||!Br&&s.origin===wh())}catch{}if(!i||n.url!=="/play"||Vs.clients.size>=100){e.destroy();return}Vs.handleUpgrade(n,e,t,s=>Vs.emit("connection",s,n))});function ui(n,e){n?.readyState===1&&n.send(typeof e=="string"?e:JSON.stringify(e))}function kr(n,e){let t=JSON.stringify(e);for(let i of n.slots)i?.ws?.readyState===1&&(e.type!=="tick"||i.ws.bufferedAmount<72e3)&&ui(i.ws,t)}function Fr(n){kr(n,{type:"lobby",land:n.land,rules:n.rules,revision:n.revision,players:n.slots.map(e=>e?.ws?{hero:e.opt.hero,design:e.opt.looks[e.opt.hero].design,blade:e.opt.blade,ready:e.ready}:null),score:n.score})}function bh(n){return n.slots.some(e=>!e?.ws||!e.loaded||e.pause)}function ya(n){n.game&&(n.game.clear(),kr(n,{type:"wait",value:bh(n),lost:n.slots.some(e=>!e?.ws),pause:n.slots.map(e=>!!e?.pause)}))}function Sg(n,e){let t=n.slots[e];ui(t.ws,{type:"init",rules:n.rules,players:n.slots.map(i=>i.opt),land:n.land,score:n.score,round:n.round})}function rb(n){let e=n.slots.map(t=>t.opt);!n.rules.format&&e[0].blade.color===e[1].blade.color&&(e[1].blade.color=e[0].blade.color==="#ff3825"?"#28dcff":"#ff3825"),n.game=new _a(e,n.land,n.rules),n.round++,n.count=3,n.post=0,n.total=0,n.slots.forEach((t,i)=>{t.loaded=t.pause=t.ready=!1,Sg(n,i)})}function ob(n){let e=n.game.victor;n.score[e]++,n.game=null,kr(n,{type:"result",winner:e,score:n.score}),Fr(n)}function xa(n,e){Hi.delete(n.code);for(let t of n.slots)t?.ws&&(t.ws.room=null,ui(t.ws,{type:"closed",why:e}),t.ws.close(1e3))}function Or(n,e){ui(n,{type:"error",why:e})}function ab(n,e){let t=String(e.code||"").trim().toUpperCase(),i=Hi.get(t),s=0;if(e.type==="make"){if(Hi.size>=45)return Or(n,"\u0421\u0435\u0440\u0432\u0435\u0440 \u0437\u0430\u043D\u044F\u0442");do t=Array.from({length:8},()=>fg[(0,va.randomInt)(fg.length)]).join("");while(Hi.has(t));i={code:t,slots:[null,null],revision:0,rules:Dr(e.rules),land:Number.isInteger(e.land)&&e.land>=0&&e.land<6?e.land:0,round:0,score:[0,0],time:Date.now()},Hi.set(t,i)}else if(i)if(e.ticket){if(s=i.slots.findIndex(a=>a&&a.ticket===e.ticket),s<0)return Or(n,"\u0412\u0440\u0435\u043C\u044F \u0432\u043E\u0437\u0432\u0440\u0430\u0442\u0430 \u0438\u0441\u0442\u0435\u043A\u043B\u043E");let o=i.slots[s].ws;o&&(o.room=null,o.close(1e3))}else{if(s=1,i.slots[s])return Or(n,"\u0412 \u044D\u0442\u043E\u0439 \u043A\u043E\u043C\u043D\u0430\u0442\u0435 \u0443\u0436\u0435 \u0434\u0432\u0430 \u0438\u0433\u0440\u043E\u043A\u0430");if(!i.slots[0]?.ws)return Or(n,"\u0421\u043E\u0437\u0434\u0430\u0442\u0435\u043B\u044C \u043A\u043E\u043C\u043D\u0430\u0442\u044B \u043E\u0442\u043A\u043B\u044E\u0447\u0438\u043B\u0441\u044F")}else return Or(n,"\u041A\u043E\u043C\u043D\u0430\u0442\u0430 \u043D\u0435 \u043D\u0430\u0439\u0434\u0435\u043D\u0430. \u041F\u0440\u043E\u0432\u0435\u0440\u044C\u0442\u0435 \u043A\u043E\u0434.");let r=i.slots[s]??={ticket:(0,va.randomBytes)(18).toString("base64url"),opt:Mh(e.opt||{}),ready:!1,spoken:0};if(r.ws=n,r.until=0,r.loaded=!1,r.pause=!1,n.room=i,n.seat=s,i.time=Date.now(),ui(n,{type:"joined",ticket:r.ticket,seat:s,code:t,local:Br}),s===0){let a=(Br&&(n.domain.startsWith("127.")||n.domain.startsWith("localhost:"))?wh():n.origin).replace(/\/$/,"")+"/#"+t;xg.default.toDataURL(a,{width:300,margin:3,errorCorrectionLevel:"M"}).then(l=>ui(n,{type:"invite",url:a,qr:l})).catch(()=>ui(n,{type:"invite",url:a}))}i.game?(Sg(i,s),ya(i)):Fr(i)}function lb(n,e){if(!e||typeof e!="object")return;if(e.type==="ping"){Number.isFinite(e.t)&&ui(n,{type:"pong",t:e.t});return}let t=n.room;if(!t){(e.type==="join"||e.type==="make")&&Date.now()-(n.lastJoin||0)>450&&(n.lastJoin=Date.now(),ab(n,e));return}let i=n.seat,s=t.slots[i],r=Date.now();if(t.time=r,e.type==="leave"){xa(t,"\u0412\u0442\u043E\u0440\u043E\u0439 \u0438\u0433\u0440\u043E\u043A \u0432\u044B\u0448\u0435\u043B \u0438\u0437 \u043A\u043E\u043C\u043D\u0430\u0442\u044B");return}if(!t.game){if(i===0&&(e.type==="rules"||e.type==="land")){if(Number.isInteger(e.land)&&e.land>=0&&e.land<6&&(t.land=e.land),e.rules){let o=Dr(e.rules);!!t.rules.format!=!!o.format&&(t.score=[0,0]),t.rules=o}t.revision++;for(let o of t.slots)o&&(o.ready=!1);Fr(t);return}e.type==="ready"&&(s.ready=!!e.value&&(e.revision??0)===t.revision,e.opt&&(s.opt=Mh(e.opt)),t.slots.every(o=>o?.ws&&o.ready)?rb(t):Fr(t));return}if(e.type==="loaded"){s.loaded=!0,ya(t);return}if(e.type==="pause"){s.pause=!!e.value,ya(t);return}bh(t)||(e.type==="say"&&Number.isInteger(e.id)&&e.id>=0&&e.id<20&&r-s.spoken>2400&&(s.spoken=r,kr(t,{type:"say",seat:i,id:e.id})),e.type==="input"&&t.count<=0&&!t.post&&t.game.input(i,e))}Vs.on("connection",(n,e)=>{n.domain=e.headers.host,n.origin=e.headers.origin,n.live=!0,n.on("pong",()=>n.live=!0);let t=Date.now(),i=0;n.on("error",()=>{}),n.on("message",(s,r)=>{if(Date.now()-t>1e3&&(i=0,t=Date.now()),r||++i>180){n.close(1008);return}try{lb(n,JSON.parse(s.toString()))}catch{n.close(1007)}}),n.on("close",()=>{Eh=Date.now();let s=n.room;if(!s)return;let r=s.slots[n.seat];r?.ws===n&&(r.ws=null,r.ready=!1,r.until=Date.now()+32e3,s.game?ya(s):Fr(s))})});var dg=performance.now(),pg=0,Sh=0;setInterval(()=>{let n=performance.now();for(Sh+=Math.min(.1,(n-dg)/1e3),dg=n;Sh>=.01;){Sh-=.01,pg++;for(let e of Hi.values())if(!(!e.game||bh(e)))try{if(e.count>0)e.count=Math.max(0,e.count-.01);else if(e.game.tick(.01),e.total+=.01,e.game.victor!=null&&(e.post+=.01)>1.85){ob(e);continue}pg%4===0&&kr(e,{...e.game.snapshot(),count:Math.ceil(e.count)})}catch(t){console.error("Simulation error",t.message),xa(e,"\u041E\u0448\u0438\u0431\u043A\u0430 \u043C\u0430\u0442\u0447\u0430. \u0421\u043E\u0437\u0434\u0430\u0439\u0442\u0435 \u043D\u043E\u0432\u0443\u044E \u043A\u043E\u043C\u043D\u0430\u0442\u0443.")}}},8);setInterval(()=>{for(let n of Hi.values())n.slots.some(e=>e&&!e.ws&&e.until<Date.now())?xa(n,"\u0421\u043E\u043F\u0435\u0440\u043D\u0438\u043A \u043D\u0435 \u0432\u0435\u0440\u043D\u0443\u043B\u0441\u044F \u0437\u0430 32 \u0441\u0435\u043A\u0443\u043D\u0434\u044B"):Date.now()-n.time>18e5&&xa(n,"\u0412\u0440\u0435\u043C\u044F \u043E\u0436\u0438\u0434\u0430\u043D\u0438\u044F \u0438\u0441\u0442\u0435\u043A\u043B\u043E");for(let n of Vs.clients){if(!n.live){n.terminate();continue}n.live=!1,n.ping()}Br&&process.env.VESPER_AUTO_STOP&&Date.now()-Eh>12e5&&!Vs.clients.size&&process.exit(0)},8e3);Ma.on("error",n=>{console.error(n.message),process.exit(1)});Ma.listen(vg,Mg,()=>console.log("Vesper 2.0  "+wh()));
