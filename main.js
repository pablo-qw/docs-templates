var fE=Object.defineProperty,hE=Object.defineProperties;var gE=Object.getOwnPropertyDescriptors;var ph=Object.getOwnPropertySymbols;var vE=Object.prototype.hasOwnProperty,yE=Object.prototype.propertyIsEnumerable;var fh=(t,n,e)=>n in t?fE(t,n,{enumerable:!0,configurable:!0,writable:!0,value:e}):t[n]=e,E=(t,n)=>{for(var e in n||={})vE.call(n,e)&&fh(t,e,n[e]);if(ph)for(var e of ph(n))yE.call(n,e)&&fh(t,e,n[e]);return t},te=(t,n)=>hE(t,gE(n));var ro=[null],Va=[!1],ci=1,bE=null,ze=Symbol("SIGNAL");function I(t){let n=ro[0];return ro[0]=t,n}function za(){return ro[0]}var di={version:0,lastCleanEpoch:0,dirty:!1,producers:void 0,producersTail:void 0,consumers:void 0,consumersTail:void 0,recomputing:!1,consumerAllowSignalWrites:!1,consumerIsAlwaysLive:!1,kind:"unknown",producerMustRecompute:()=>!1,producerRecomputeValue:()=>{},consumerMarkedDirty:()=>{},consumerOnSignalRead:()=>{}};function jn(t){if(Va[0])throw new Error("");let n=ro[0];if(n===null)return;n.consumerOnSignalRead(t);let e=n.producersTail;if(e!==void 0&&e.producer===t)return;let i,r=n.recomputing;if(r&&(i=e!==void 0?e.nextProducer:n.producers,i!==void 0&&i.producer===t)){n.producersTail=i,i.lastReadVersion=t.version,i.knownValidAtEpoch=ci;return}let o=t.consumersTail;if(o!==void 0&&o.consumer===n&&(!r||o.knownValidAtEpoch===ci))return;let a=Qi(n),s={producer:t,consumer:n,nextProducer:i,prevConsumer:void 0,knownValidAtEpoch:ci,lastReadVersion:t.version,nextConsumer:void 0};n.producersTail=s,e!==void 0?e.nextProducer=s:n.producers=s,a&&yh(t,s)}function hh(){ci++}function oo(t){if(!(Qi(t)&&!t.dirty)&&!(!t.dirty&&t.lastCleanEpoch===ci)){if(!t.producerMustRecompute(t)&&!Xi(t)){Ha(t);return}t.producerRecomputeValue(t),Ha(t)}}function yd(t){if(t.consumers===void 0)return;let n=Va[0];Va[0]=!0;try{for(let e=t.consumers;e!==void 0;e=e.nextConsumer){let i=e.consumer;i.dirty||_E(i)}}finally{Va[0]=n}}function bd(){return ro[0]?.consumerAllowSignalWrites!==!1}function _E(t){t.dirty=!0,yd(t),t.consumerMarkedDirty?.(t)}function Ha(t){t.dirty=!1,t.lastCleanEpoch=ci}function Bn(t){return t&&gh(t),I(t)}function gh(t){if(t.producersTail?.knownValidAtEpoch===ci){let n=t.producers;for(;n!==void 0;)n.knownValidAtEpoch=null,n=n.nextProducer}t.producersTail=void 0,t.recomputing=!0}function ui(t,n){I(n),t&&vh(t)}function vh(t){t.recomputing=!1;let n=t.producersTail,e=n!==void 0?n.nextProducer:t.producers;if(e!==void 0){if(Qi(t))do e=_d(e);while(e!==void 0);n!==void 0?n.nextProducer=void 0:t.producers=void 0}}function Xi(t){for(let n=t.producers;n!==void 0;n=n.nextProducer){let e=n.producer,i=n.lastReadVersion;if(i!==e.version||(oo(e),i!==e.version))return!0}return!1}function Hn(t){if(Qi(t)){let n=t.producers;for(;n!==void 0;)n=_d(n)}t.producers=void 0,t.producersTail=void 0,t.consumers=void 0,t.consumersTail=void 0}function yh(t,n){let e=t.consumersTail,i=Qi(t);if(e!==void 0?(n.nextConsumer=e.nextConsumer,e.nextConsumer=n):(n.nextConsumer=void 0,t.consumers=n),n.prevConsumer=e,t.consumersTail=n,!i)for(let r=t.producers;r!==void 0;r=r.nextProducer)yh(r.producer,r)}function _d(t){let n=t.producer,e=t.nextProducer,i=t.nextConsumer,r=t.prevConsumer;if(t.nextConsumer=void 0,t.prevConsumer=void 0,i!==void 0?i.prevConsumer=r:n.consumersTail=r,r!==void 0)r.nextConsumer=i;else if(n.consumers=i,!Qi(n)){let o=n.producers;for(;o!==void 0;)o=_d(o)}return e}function Qi(t){return t.consumerIsAlwaysLive||t.consumers!==void 0}function Ua(t){bE?.(t)}function $a(t,n){return Object.is(t,n)}function ao(t,n){let e=Object.create(wE);e.computation=t,n!==void 0&&(e.equal=n);let i=()=>{if(oo(e),jn(e),e.value===li)throw e.error;return e.value};return i[ze]=e,Ua(e),i}var ja=Symbol("UNSET"),Ba=Symbol("COMPUTING"),li=Symbol("ERRORED"),wE=te(E({},di),{value:ja,dirty:!0,error:null,equal:$a,kind:"computed",producerMustRecompute(t){return t.value===ja||t.value===Ba},producerRecomputeValue(t){if(t.value===Ba)throw new Error("");let n=t.value;t.value=Ba;let e=Bn(t),i,r=!1;try{i=t.computation(),I(null),r=n!==ja&&n!==li&&i!==li&&t.equal(n,i),t.error=null}catch(o){i=li,t.error=o}finally{ui(t,e)}if(r){t.value=n;return}t.value=i,t.version++}});function CE(){throw new Error}var bh=CE;function _h(t){bh(t)}function wd(t){bh=t}var xE=null;function Cd(t,n){let e=Object.create(Ji);e.value=t,n!==void 0&&(e.equal=n);let i=()=>wh(e);return i[ze]=e,Ua(e),[i,a=>mi(e,a),a=>xd(e,a)]}function wh(t){return jn(t),t.value}function mi(t,n){bd()||_h(t),t.equal(t.value,n)||(t.value=n,EE(t))}function xd(t,n){bd()||_h(t),mi(t,n(t.value))}var Ji=te(E({},di),{equal:$a,value:void 0,kind:"signal"});function EE(t){t.version++,hh(),yd(t),xE?.(t)}var Ed=te(E({},di),{consumerIsAlwaysLive:!0,consumerAllowSignalWrites:!0,dirty:!0,kind:"effect"});function Sd(t){if(t.dirty=!1,t.version>0&&!Xi(t))return;t.version++;let n=Bn(t);try{t.cleanup(),t.fn()}finally{ui(t,n)}}var Dd=[void 0];function Ga(){return Dd[0]}function on(t){let n=Dd[0];return Dd[0]=t,n}var Ch=Symbol("NotFound");function er(t){return t===Ch||t?.name==="\u0275NotFound"}function xh(t){let n=I(null);try{return t()}finally{I(n)}}function q(t){return typeof t=="function"}function Wa(t){let e=t(i=>{Error.call(i),i.stack=new Error().stack});return e.prototype=Object.create(Error.prototype),e.prototype.constructor=e,e}var qa=Wa(t=>function(e){t(this),this.message=e?`${e.length} errors occurred during unsubscription:
${e.map((i,r)=>`${r+1}) ${i.toString()}`).join(`
  `)}`:"",this.name="UnsubscriptionError",this.errors=e});function pi(t,n){if(t){let e=t.indexOf(n);0<=e&&t.splice(e,1)}}var ge=class t{constructor(n){this.initialTeardown=n,this.closed=!1,this._parentage=null,this._finalizers=null}unsubscribe(){let n;if(!this.closed){this.closed=!0;let{_parentage:e}=this;if(e)if(this._parentage=null,Array.isArray(e))for(let o of e)o.remove(this);else e.remove(this);let{initialTeardown:i}=this;if(q(i))try{i()}catch(o){n=o instanceof qa?o.errors:[o]}let{_finalizers:r}=this;if(r){this._finalizers=null;for(let o of r)try{Eh(o)}catch(a){n=n??[],a instanceof qa?n=[...n,...a.errors]:n.push(a)}}if(n)throw new qa(n)}}add(n){var e;if(n&&n!==this)if(this.closed)Eh(n);else{if(n instanceof t){if(n.closed||n._hasParent(this))return;n._addParent(this)}(this._finalizers=(e=this._finalizers)!==null&&e!==void 0?e:[]).push(n)}}_hasParent(n){let{_parentage:e}=this;return e===n||Array.isArray(e)&&e.includes(n)}_addParent(n){let{_parentage:e}=this;this._parentage=Array.isArray(e)?(e.push(n),e):e?[e,n]:n}_removeParent(n){let{_parentage:e}=this;e===n?this._parentage=null:Array.isArray(e)&&pi(e,n)}remove(n){let{_finalizers:e}=this;e&&pi(e,n),n instanceof t&&n._removeParent(this)}};ge.EMPTY=(()=>{let t=new ge;return t.closed=!0,t})();var Id=ge.EMPTY;function Ya(t){return t instanceof ge||t&&"closed"in t&&q(t.remove)&&q(t.add)&&q(t.unsubscribe)}function Eh(t){q(t)?t():t.unsubscribe()}var Wt={onUnhandledError:null,onStoppedNotification:null,Promise:void 0,useDeprecatedSynchronousErrorHandling:!1,useDeprecatedNextContext:!1};var tr={setTimeout(t,n,...e){let{delegate:i}=tr;return i?.setTimeout?i.setTimeout(t,n,...e):setTimeout(t,n,...e)},clearTimeout(t){let{delegate:n}=tr;return(n?.clearTimeout||clearTimeout)(t)},delegate:void 0};function Ka(t){tr.setTimeout(()=>{let{onUnhandledError:n}=Wt;if(n)n(t);else throw t})}function so(){}var Sh=Md("C",void 0,void 0);function Dh(t){return Md("E",void 0,t)}function Ih(t){return Md("N",t,void 0)}function Md(t,n,e){return{kind:t,value:n,error:e}}var fi=null;function nr(t){if(Wt.useDeprecatedSynchronousErrorHandling){let n=!fi;if(n&&(fi={errorThrown:!1,error:null}),t(),n){let{errorThrown:e,error:i}=fi;if(fi=null,e)throw i}}else t()}function Mh(t){Wt.useDeprecatedSynchronousErrorHandling&&fi&&(fi.errorThrown=!0,fi.error=t)}var hi=class extends ge{constructor(n){super(),this.isStopped=!1,n?(this.destination=n,Ya(n)&&n.add(this)):this.destination=IE}static create(n,e,i){return new yn(n,e,i)}next(n){this.isStopped?Td(Ih(n),this):this._next(n)}error(n){this.isStopped?Td(Dh(n),this):(this.isStopped=!0,this._error(n))}complete(){this.isStopped?Td(Sh,this):(this.isStopped=!0,this._complete())}unsubscribe(){this.closed||(this.isStopped=!0,super.unsubscribe(),this.destination=null)}_next(n){this.destination.next(n)}_error(n){try{this.destination.error(n)}finally{this.unsubscribe()}}_complete(){try{this.destination.complete()}finally{this.unsubscribe()}}},SE=Function.prototype.bind;function Nd(t,n){return SE.call(t,n)}var Ad=class{constructor(n){this.partialObserver=n}next(n){let{partialObserver:e}=this;if(e.next)try{e.next(n)}catch(i){Za(i)}}error(n){let{partialObserver:e}=this;if(e.error)try{e.error(n)}catch(i){Za(i)}else Za(n)}complete(){let{partialObserver:n}=this;if(n.complete)try{n.complete()}catch(e){Za(e)}}},yn=class extends hi{constructor(n,e,i){super();let r;if(q(n)||!n)r={next:n??void 0,error:e??void 0,complete:i??void 0};else{let o;this&&Wt.useDeprecatedNextContext?(o=Object.create(n),o.unsubscribe=()=>this.unsubscribe(),r={next:n.next&&Nd(n.next,o),error:n.error&&Nd(n.error,o),complete:n.complete&&Nd(n.complete,o)}):r=n}this.destination=new Ad(r)}};function Za(t){Wt.useDeprecatedSynchronousErrorHandling?Mh(t):Ka(t)}function DE(t){throw t}function Td(t,n){let{onStoppedNotification:e}=Wt;e&&tr.setTimeout(()=>e(t,n))}var IE={closed:!0,next:so,error:DE,complete:so};var ir=typeof Symbol=="function"&&Symbol.observable||"@@observable";function qt(t){return t}function Nh(t){return t.length===0?qt:t.length===1?t[0]:function(e){return t.reduce((i,r)=>r(i),e)}}var $=class t{constructor(n){n&&(this._subscribe=n)}lift(n){let e=new t;return e.source=this,e.operator=n,e}subscribe(n,e,i){let r=NE(n)?n:new yn(n,e,i);return nr(()=>{let{operator:o,source:a}=this;r.add(o?o.call(r,a):a?this._subscribe(r):this._trySubscribe(r))}),r}_trySubscribe(n){try{return this._subscribe(n)}catch(e){n.error(e)}}forEach(n,e){return e=Th(e),new e((i,r)=>{let o=new yn({next:a=>{try{n(a)}catch(s){r(s),o.unsubscribe()}},error:r,complete:i});this.subscribe(o)})}_subscribe(n){var e;return(e=this.source)===null||e===void 0?void 0:e.subscribe(n)}[ir](){return this}pipe(...n){return Nh(n)(this)}toPromise(n){return n=Th(n),new n((e,i)=>{let r;this.subscribe(o=>r=o,o=>i(o),()=>e(r))})}};$.create=t=>new $(t);function Th(t){var n;return(n=t??Wt.Promise)!==null&&n!==void 0?n:Promise}function ME(t){return t&&q(t.next)&&q(t.error)&&q(t.complete)}function NE(t){return t&&t instanceof hi||ME(t)&&Ya(t)}function TE(t){return q(t?.lift)}function ie(t){return n=>{if(TE(n))return n.lift(function(e){try{return t(e,this)}catch(i){this.error(i)}});throw new TypeError("Unable to lift unknown Observable type")}}function oe(t,n,e,i,r){return new kd(t,n,e,i,r)}var kd=class extends hi{constructor(n,e,i,r,o,a){super(n),this.onFinalize=o,this.shouldUnsubscribe=a,this._next=e?function(s){try{e(s)}catch(c){n.error(c)}}:super._next,this._error=r?function(s){try{r(s)}catch(c){n.error(c)}finally{this.unsubscribe()}}:super._error,this._complete=i?function(){try{i()}catch(s){n.error(s)}finally{this.unsubscribe()}}:super._complete}unsubscribe(){var n;if(!this.shouldUnsubscribe||this.shouldUnsubscribe()){let{closed:e}=this;super.unsubscribe(),!e&&((n=this.onFinalize)===null||n===void 0||n.call(this))}}};var Ah=Wa(t=>function(){t(this),this.name="ObjectUnsubscribedError",this.message="object unsubscribed"});var x=class extends ${constructor(){super(),this.closed=!1,this.currentObservers=null,this.observers=[],this.isStopped=!1,this.hasError=!1,this.thrownError=null}lift(n){let e=new Xa(this,this);return e.operator=n,e}_throwIfClosed(){if(this.closed)throw new Ah}next(n){nr(()=>{if(this._throwIfClosed(),!this.isStopped){this.currentObservers||(this.currentObservers=Array.from(this.observers));for(let e of this.currentObservers)e.next(n)}})}error(n){nr(()=>{if(this._throwIfClosed(),!this.isStopped){this.hasError=this.isStopped=!0,this.thrownError=n;let{observers:e}=this;for(;e.length;)e.shift().error(n)}})}complete(){nr(()=>{if(this._throwIfClosed(),!this.isStopped){this.isStopped=!0;let{observers:n}=this;for(;n.length;)n.shift().complete()}})}unsubscribe(){this.isStopped=this.closed=!0,this.observers=this.currentObservers=null}get observed(){var n;return((n=this.observers)===null||n===void 0?void 0:n.length)>0}_trySubscribe(n){return this._throwIfClosed(),super._trySubscribe(n)}_subscribe(n){return this._throwIfClosed(),this._checkFinalizedStatuses(n),this._innerSubscribe(n)}_innerSubscribe(n){let{hasError:e,isStopped:i,observers:r}=this;return e||i?Id:(this.currentObservers=null,r.push(n),new ge(()=>{this.currentObservers=null,pi(r,n)}))}_checkFinalizedStatuses(n){let{hasError:e,thrownError:i,isStopped:r}=this;e?n.error(i):r&&n.complete()}asObservable(){let n=new $;return n.source=this,n}};x.create=(t,n)=>new Xa(t,n);var Xa=class extends x{constructor(n,e){super(),this.destination=n,this.source=e}next(n){var e,i;(i=(e=this.destination)===null||e===void 0?void 0:e.next)===null||i===void 0||i.call(e,n)}error(n){var e,i;(i=(e=this.destination)===null||e===void 0?void 0:e.error)===null||i===void 0||i.call(e,n)}complete(){var n,e;(e=(n=this.destination)===null||n===void 0?void 0:n.complete)===null||e===void 0||e.call(n)}_subscribe(n){var e,i;return(i=(e=this.source)===null||e===void 0?void 0:e.subscribe(n))!==null&&i!==void 0?i:Id}};var gi=class extends x{constructor(n){super(),this._value=n}get value(){return this.getValue()}_subscribe(n){let e=super._subscribe(n);return!e.closed&&n.next(this._value),e}getValue(){let{hasError:n,thrownError:e,_value:i}=this;if(n)throw e;return this._throwIfClosed(),i}next(n){super.next(this._value=n)}};var co={now(){return(co.delegate||Date).now()},delegate:void 0};var Qa=class extends x{constructor(n=1/0,e=1/0,i=co){super(),this._bufferSize=n,this._windowTime=e,this._timestampProvider=i,this._buffer=[],this._infiniteTimeWindow=!0,this._infiniteTimeWindow=e===1/0,this._bufferSize=Math.max(1,n),this._windowTime=Math.max(1,e)}next(n){let{isStopped:e,_buffer:i,_infiniteTimeWindow:r,_timestampProvider:o,_windowTime:a}=this;e||(i.push(n),!r&&i.push(o.now()+a)),this._trimBuffer(),super.next(n)}_subscribe(n){this._throwIfClosed(),this._trimBuffer();let e=this._innerSubscribe(n),{_infiniteTimeWindow:i,_buffer:r}=this,o=r.slice();for(let a=0;a<o.length&&!n.closed;a+=i?1:2)n.next(o[a]);return this._checkFinalizedStatuses(n),e}_trimBuffer(){let{_bufferSize:n,_timestampProvider:e,_buffer:i,_infiniteTimeWindow:r}=this,o=(r?1:2)*n;if(n<1/0&&o<i.length&&i.splice(0,i.length-o),!r){let a=e.now(),s=0;for(let c=1;c<i.length&&i[c]<=a;c+=2)s=c;s&&i.splice(0,s+1)}}};var Ja=class extends ge{constructor(n,e){super()}schedule(n,e=0){return this}};var lo={setInterval(t,n,...e){let{delegate:i}=lo;return i?.setInterval?i.setInterval(t,n,...e):setInterval(t,n,...e)},clearInterval(t){let{delegate:n}=lo;return(n?.clearInterval||clearInterval)(t)},delegate:void 0};var es=class extends Ja{constructor(n,e){super(n,e),this.scheduler=n,this.work=e,this.pending=!1}schedule(n,e=0){var i;if(this.closed)return this;this.state=n;let r=this.id,o=this.scheduler;return r!=null&&(this.id=this.recycleAsyncId(o,r,e)),this.pending=!0,this.delay=e,this.id=(i=this.id)!==null&&i!==void 0?i:this.requestAsyncId(o,this.id,e),this}requestAsyncId(n,e,i=0){return lo.setInterval(n.flush.bind(n,this),i)}recycleAsyncId(n,e,i=0){if(i!=null&&this.delay===i&&this.pending===!1)return e;e!=null&&lo.clearInterval(e)}execute(n,e){if(this.closed)return new Error("executing a cancelled action");this.pending=!1;let i=this._execute(n,e);if(i)return i;this.pending===!1&&this.id!=null&&(this.id=this.recycleAsyncId(this.scheduler,this.id,null))}_execute(n,e){let i=!1,r;try{this.work(n)}catch(o){i=!0,r=o||new Error("Scheduled action threw falsy error")}if(i)return this.unsubscribe(),r}unsubscribe(){if(!this.closed){let{id:n,scheduler:e}=this,{actions:i}=e;this.work=this.state=this.scheduler=null,this.pending=!1,pi(i,this),n!=null&&(this.id=this.recycleAsyncId(e,n,null)),this.delay=null,super.unsubscribe()}}};var rr=class t{constructor(n,e=t.now){this.schedulerActionCtor=n,this.now=e}schedule(n,e=0,i){return new this.schedulerActionCtor(this,n).schedule(i,e)}};rr.now=co.now;var ts=class extends rr{constructor(n,e=rr.now){super(n,e),this.actions=[],this._active=!1}flush(n){let{actions:e}=this;if(this._active){e.push(n);return}let i;this._active=!0;do if(i=n.execute(n.state,n.delay))break;while(n=e.shift());if(this._active=!1,i){for(;n=e.shift();)n.unsubscribe();throw i}}};var uo=new ts(es),kh=uo;var vi=new $(t=>t.complete());function ns(t){return t&&q(t.schedule)}function Rd(t){return t[t.length-1]}function is(t){return q(Rd(t))?t.pop():void 0}function an(t){return ns(Rd(t))?t.pop():void 0}function Rh(t,n){return typeof Rd(t)=="number"?t.pop():n}function Fh(t,n,e,i){function r(o){return o instanceof e?o:new e(function(a){a(o)})}return new(e||(e=Promise))(function(o,a){function s(d){try{l(i.next(d))}catch(u){a(u)}}function c(d){try{l(i.throw(d))}catch(u){a(u)}}function l(d){d.done?o(d.value):r(d.value).then(s,c)}l((i=i.apply(t,n||[])).next())})}function Oh(t){var n=typeof Symbol=="function"&&Symbol.iterator,e=n&&t[n],i=0;if(e)return e.call(t);if(t&&typeof t.length=="number")return{next:function(){return t&&i>=t.length&&(t=void 0),{value:t&&t[i++],done:!t}}};throw new TypeError(n?"Object is not iterable.":"Symbol.iterator is not defined.")}function yi(t){return this instanceof yi?(this.v=t,this):new yi(t)}function Ph(t,n,e){if(!Symbol.asyncIterator)throw new TypeError("Symbol.asyncIterator is not defined.");var i=e.apply(t,n||[]),r,o=[];return r=Object.create((typeof AsyncIterator=="function"?AsyncIterator:Object).prototype),s("next"),s("throw"),s("return",a),r[Symbol.asyncIterator]=function(){return this},r;function a(p){return function(h){return Promise.resolve(h).then(p,u)}}function s(p,h){i[p]&&(r[p]=function(y){return new Promise(function(b,N){o.push([p,y,b,N])>1||c(p,y)})},h&&(r[p]=h(r[p])))}function c(p,h){try{l(i[p](h))}catch(y){f(o[0][3],y)}}function l(p){p.value instanceof yi?Promise.resolve(p.value.v).then(d,u):f(o[0][2],p)}function d(p){c("next",p)}function u(p){c("throw",p)}function f(p,h){p(h),o.shift(),o.length&&c(o[0][0],o[0][1])}}function Lh(t){if(!Symbol.asyncIterator)throw new TypeError("Symbol.asyncIterator is not defined.");var n=t[Symbol.asyncIterator],e;return n?n.call(t):(t=typeof Oh=="function"?Oh(t):t[Symbol.iterator](),e={},i("next"),i("throw"),i("return"),e[Symbol.asyncIterator]=function(){return this},e);function i(o){e[o]=t[o]&&function(a){return new Promise(function(s,c){a=t[o](a),r(s,c,a.done,a.value)})}}function r(o,a,s,c){Promise.resolve(c).then(function(l){o({value:l,done:s})},a)}}var rs=(t=>t&&typeof t.length=="number"&&typeof t!="function");function os(t){return q(t?.then)}function as(t){return q(t[ir])}function ss(t){return Symbol.asyncIterator&&q(t?.[Symbol.asyncIterator])}function cs(t){return new TypeError(`You provided ${t!==null&&typeof t=="object"?"an invalid object":`'${t}'`} where a stream was expected. You can provide an Observable, Promise, ReadableStream, Array, AsyncIterable, or Iterable.`)}function AE(){return typeof Symbol!="function"||!Symbol.iterator?"@@iterator":Symbol.iterator}var ls=AE();function ds(t){return q(t?.[ls])}function us(t){return Ph(this,arguments,function*(){let e=t.getReader();try{for(;;){let{value:i,done:r}=yield yi(e.read());if(r)return yield yi(void 0);yield yield yi(i)}}finally{e.releaseLock()}})}function ms(t){return q(t?.getReader)}function xe(t){if(t instanceof $)return t;if(t!=null){if(as(t))return kE(t);if(rs(t))return RE(t);if(os(t))return OE(t);if(ss(t))return Vh(t);if(ds(t))return FE(t);if(ms(t))return PE(t)}throw cs(t)}function kE(t){return new $(n=>{let e=t[ir]();if(q(e.subscribe))return e.subscribe(n);throw new TypeError("Provided object does not correctly implement Symbol.observable")})}function RE(t){return new $(n=>{for(let e=0;e<t.length&&!n.closed;e++)n.next(t[e]);n.complete()})}function OE(t){return new $(n=>{t.then(e=>{n.closed||(n.next(e),n.complete())},e=>n.error(e)).then(null,Ka)})}function FE(t){return new $(n=>{for(let e of t)if(n.next(e),n.closed)return;n.complete()})}function Vh(t){return new $(n=>{LE(t,n).catch(e=>n.error(e))})}function PE(t){return Vh(us(t))}function LE(t,n){var e,i,r,o;return Fh(this,void 0,void 0,function*(){try{for(e=Lh(t);i=yield e.next(),!i.done;){let a=i.value;if(n.next(a),n.closed)return}}catch(a){r={error:a}}finally{try{i&&!i.done&&(o=e.return)&&(yield o.call(e))}finally{if(r)throw r.error}}n.complete()})}function ht(t,n,e,i=0,r=!1){let o=n.schedule(function(){e(),r?t.add(this.schedule(null,i)):this.unsubscribe()},i);if(t.add(o),!r)return o}function ps(t,n=0){return ie((e,i)=>{e.subscribe(oe(i,r=>ht(i,t,()=>i.next(r),n),()=>ht(i,t,()=>i.complete(),n),r=>ht(i,t,()=>i.error(r),n)))})}function fs(t,n=0){return ie((e,i)=>{i.add(t.schedule(()=>e.subscribe(i),n))})}function jh(t,n){return xe(t).pipe(fs(n),ps(n))}function Bh(t,n){return xe(t).pipe(fs(n),ps(n))}function Hh(t,n){return new $(e=>{let i=0;return n.schedule(function(){i===t.length?e.complete():(e.next(t[i++]),e.closed||this.schedule())})})}function zh(t,n){return new $(e=>{let i;return ht(e,n,()=>{i=t[ls](),ht(e,n,()=>{let r,o;try{({value:r,done:o}=i.next())}catch(a){e.error(a);return}o?e.complete():e.next(r)},0,!0)}),()=>q(i?.return)&&i.return()})}function hs(t,n){if(!t)throw new Error("Iterable cannot be null");return new $(e=>{ht(e,n,()=>{let i=t[Symbol.asyncIterator]();ht(e,n,()=>{i.next().then(r=>{r.done?e.complete():e.next(r.value)})},0,!0)})})}function Uh(t,n){return hs(us(t),n)}function $h(t,n){if(t!=null){if(as(t))return jh(t,n);if(rs(t))return Hh(t,n);if(os(t))return Bh(t,n);if(ss(t))return hs(t,n);if(ds(t))return zh(t,n);if(ms(t))return Uh(t,n)}throw cs(t)}function kt(t,n){return n?$h(t,n):xe(t)}function et(...t){let n=an(t);return kt(t,n)}function Od(t,n){let e=q(t)?t:()=>t,i=r=>r.error(e());return new $(n?r=>n.schedule(i,0,r):i)}function Gh(t){return t instanceof Date&&!isNaN(t)}function fe(t,n){return ie((e,i)=>{let r=0;e.subscribe(oe(i,o=>{i.next(t.call(n,o,r++))}))})}var{isArray:VE}=Array;function jE(t,n){return VE(n)?t(...n):t(n)}function gs(t){return fe(n=>jE(t,n))}var{isArray:BE}=Array,{getPrototypeOf:HE,prototype:zE,keys:UE}=Object;function vs(t){if(t.length===1){let n=t[0];if(BE(n))return{args:n,keys:null};if($E(n)){let e=UE(n);return{args:e.map(i=>n[i]),keys:e}}}return{args:t,keys:null}}function $E(t){return t&&typeof t=="object"&&HE(t)===zE}function ys(t,n){return t.reduce((e,i,r)=>(e[i]=n[r],e),{})}function Fd(...t){let n=an(t),e=is(t),{args:i,keys:r}=vs(t);if(i.length===0)return kt([],n);let o=new $(GE(i,n,r?a=>ys(r,a):qt));return e?o.pipe(gs(e)):o}function GE(t,n,e=qt){return i=>{Wh(n,()=>{let{length:r}=t,o=new Array(r),a=r,s=r;for(let c=0;c<r;c++)Wh(n,()=>{let l=kt(t[c],n),d=!1;l.subscribe(oe(i,u=>{o[c]=u,d||(d=!0,s--),s||i.next(e(o.slice()))},()=>{--a||i.complete()}))},i)},i)}}function Wh(t,n,e){t?ht(e,t,n):n()}function qh(t,n,e,i,r,o,a,s){let c=[],l=0,d=0,u=!1,f=()=>{u&&!c.length&&!l&&n.complete()},p=y=>l<i?h(y):c.push(y),h=y=>{o&&n.next(y),l++;let b=!1;xe(e(y,d++)).subscribe(oe(n,N=>{r?.(N),o?p(N):n.next(N)},()=>{b=!0},void 0,()=>{if(b)try{for(l--;c.length&&l<i;){let N=c.shift();a?ht(n,a,()=>h(N)):h(N)}f()}catch(N){n.error(N)}}))};return t.subscribe(oe(n,p,()=>{u=!0,f()})),()=>{s?.()}}function or(t,n,e=1/0){return q(n)?or((i,r)=>fe((o,a)=>n(i,o,r,a))(xe(t(i,r))),e):(typeof n=="number"&&(e=n),ie((i,r)=>qh(i,r,t,e)))}function bs(t=1/0){return or(qt,t)}function Yh(){return bs(1)}function ar(...t){return Yh()(kt(t,an(t)))}function mo(...t){let n=is(t),{args:e,keys:i}=vs(t),r=new $(o=>{let{length:a}=e;if(!a){o.complete();return}let s=new Array(a),c=a,l=a;for(let d=0;d<a;d++){let u=!1;xe(e[d]).subscribe(oe(o,f=>{u||(u=!0,l--),s[d]=f},()=>c--,void 0,()=>{(!c||!u)&&(l||o.next(i?ys(i,s):s),o.complete())}))}});return n?r.pipe(gs(n)):r}function Kh(t=0,n,e=kh){let i=-1;return n!=null&&(ns(n)?e=n:i=n),new $(r=>{let o=Gh(t)?+t-e.now():t;o<0&&(o=0);let a=0;return e.schedule(function(){r.closed||(r.next(a++),0<=i?this.schedule(void 0,i):r.complete())},o)})}function sr(...t){let n=an(t),e=Rh(t,1/0),i=t;return i.length?i.length===1?xe(i[0]):bs(e)(kt(i,n)):vi}function st(t,n){return ie((e,i)=>{let r=0;e.subscribe(oe(i,o=>t.call(n,o,r++)&&i.next(o)))})}function Zh(t){return ie((n,e)=>{let i=!1,r=null,o=null,a=!1,s=()=>{if(o?.unsubscribe(),o=null,i){i=!1;let l=r;r=null,e.next(l)}a&&e.complete()},c=()=>{o=null,a&&e.complete()};n.subscribe(oe(e,l=>{i=!0,r=l,o||xe(t(l)).subscribe(o=oe(e,s,c))},()=>{a=!0,(!i||!o||o.closed)&&e.complete()}))})}function _s(t,n=uo){return Zh(()=>Kh(t,n))}function ws(t){return ie((n,e)=>{let i=null,r=!1,o;i=n.subscribe(oe(e,void 0,void 0,a=>{o=xe(t(a,ws(t)(n))),i?(i.unsubscribe(),i=null,o.subscribe(e)):r=!0})),r&&(i.unsubscribe(),i=null,o.subscribe(e))})}function Pd(t,n){return q(n)?or(t,n,1):or(t,1)}function po(t,n=uo){return ie((e,i)=>{let r=null,o=null,a=null,s=()=>{if(r){r.unsubscribe(),r=null;let l=o;o=null,i.next(l)}};function c(){let l=a+t,d=n.now();if(d<l){r=this.schedule(void 0,l-d),i.add(r);return}s()}e.subscribe(oe(i,l=>{o=l,a=n.now(),r||(r=n.schedule(c,t),i.add(r))},()=>{s(),i.complete()},void 0,()=>{o=r=null}))})}function fo(t){return t<=0?()=>vi:ie((n,e)=>{let i=0;n.subscribe(oe(e,r=>{++i<=t&&(e.next(r),t<=i&&e.complete())}))})}function Cs(t,n=qt){return t=t??WE,ie((e,i)=>{let r,o=!0;e.subscribe(oe(i,a=>{let s=n(a);(o||!t(r,s))&&(o=!1,r=s,i.next(a))}))})}function WE(t,n){return t===n}function ho(t){return ie((n,e)=>{try{n.subscribe(e)}finally{e.add(t)}})}function xs(){return ie((t,n)=>{let e,i=!1;t.subscribe(oe(n,r=>{let o=e;e=r,i&&n.next([o,r]),i=!0}))})}function go(t={}){let{connector:n=()=>new x,resetOnError:e=!0,resetOnComplete:i=!0,resetOnRefCountZero:r=!0}=t;return o=>{let a,s,c,l=0,d=!1,u=!1,f=()=>{s?.unsubscribe(),s=void 0},p=()=>{f(),a=c=void 0,d=u=!1},h=()=>{let y=a;p(),y?.unsubscribe()};return ie((y,b)=>{l++,!u&&!d&&f();let N=c=c??n();b.add(()=>{l--,l===0&&!u&&!d&&(s=Ld(h,r))}),N.subscribe(b),!a&&l>0&&(a=new yn({next:T=>N.next(T),error:T=>{u=!0,f(),s=Ld(p,e,T),N.error(T)},complete:()=>{d=!0,f(),s=Ld(p,i),N.complete()}}),xe(y).subscribe(a))})(o)}}function Ld(t,n,...e){if(n===!0){t();return}if(n===!1)return;let i=new yn({next:()=>{i.unsubscribe(),t()}});return xe(n(...e)).subscribe(i)}function Es(t,n,e){let i,r=!1;return t&&typeof t=="object"?{bufferSize:i=1/0,windowTime:n=1/0,refCount:r=!1,scheduler:e}=t:i=t??1/0,go({connector:()=>new Qa(i,n,e),resetOnError:!0,resetOnComplete:!1,resetOnRefCountZero:r})}function vo(t){return st((n,e)=>t<=e)}function Yt(...t){let n=an(t);return ie((e,i)=>{(n?ar(t,e,n):ar(t,e)).subscribe(i)})}function yo(t,n){return ie((e,i)=>{let r=null,o=0,a=!1,s=()=>a&&!r&&i.complete();e.subscribe(oe(i,c=>{r?.unsubscribe();let l=0,d=o++;xe(t(c,d)).subscribe(r=oe(i,u=>i.next(n?n(c,u,d,l++):u),()=>{r=null,s()}))},()=>{a=!0,s()}))})}function ve(t){return ie((n,e)=>{xe(t).subscribe(oe(e,()=>e.complete(),so)),!e.closed&&n.subscribe(e)})}function bi(t,n,e){let i=q(t)||n||e?{next:t,error:n,complete:e}:t;return i?ie((r,o)=>{var a;(a=i.subscribe)===null||a===void 0||a.call(i);let s=!0;r.subscribe(oe(o,c=>{var l;(l=i.next)===null||l===void 0||l.call(i,c),o.next(c)},()=>{var c;s=!1,(c=i.complete)===null||c===void 0||c.call(i),o.complete()},c=>{var l;s=!1,(l=i.error)===null||l===void 0||l.call(i,c),o.error(c)},()=>{var c,l;s&&((c=i.unsubscribe)===null||c===void 0||c.call(i)),(l=i.finalize)===null||l===void 0||l.call(i)}))}):qt}var lr=class{full;major;minor;patch;constructor(n){this.full=n;let e=n.split(".");this.major=e[0],this.minor=e[1],this.patch=e.slice(2).join(".")}},As=new lr("22.3.2");var Xd="https://angular.dev/best-practices/security#preventing-cross-site-scripting-xss",_=class extends Error{code;constructor(n,e){super(Zt(n,e)),this.code=n}};function qE(t){return`NG0${Math.abs(t)}`}function Zt(t,n){return`${qE(t)}${n?": "+n:""}`}function ye(t){for(let n in t)if(t[n]===ye)return n;throw Error("")}function tg(t,n){for(let e in n)Object.hasOwn(n,e)&&!Object.hasOwn(t,e)&&(t[e]=n[e])}function ks(t){if(typeof t=="string")return t;if(Array.isArray(t))return`[${t.map(ks).join(", ")}]`;if(t==null)return""+t;let n=t.overriddenName||t.name;if(n)return`${n}`;let e=t.toString();if(e==null)return""+e;let i=e.indexOf(`
`);return i>=0?e.slice(0,i):e}function Rs(t,n){return t?n?`${t} ${n}`:t:n||""}var YE=ye({__forward_ref__:ye});function Et(t){return t.__forward_ref__=Et,t}function tt(t){return Qd(t)?t():t}function Qd(t){return typeof t=="function"&&Object.hasOwn(t,YE)&&t.__forward_ref__===Et}function Z(t){return{token:t.token,providedIn:t.providedIn||null,factory:t.factory,value:void 0}}function K(t){return{providers:t.providers||[],imports:t.imports||[]}}function Os(t){return KE(t,Fs)}function KE(t,n){return Object.hasOwn(t,n)&&t[n]||null}function ZE(t){let n=t?.[Fs]??null;return n||null}function jd(t){return t&&Object.hasOwn(t,Ds)?t[Ds]:null}var Fs=ye({\u0275prov:ye}),Ds=ye({\u0275inj:ye}),g=class{_desc;ngMetadataName="InjectionToken";\u0275prov;constructor(n,e){this._desc=n,this.\u0275prov=void 0,typeof e=="number"?this.__NG_ELEMENT_ID__=e:e!==void 0&&(this.\u0275prov=Z({token:this,providedIn:e.providedIn||"root",factory:e.factory}))}get multi(){return this}toString(){return`InjectionToken ${this._desc}`}};function Jd(t){return t&&!!t.\u0275providers}var Eo=ye({\u0275cmp:ye}),So=ye({\u0275dir:ye}),eu=ye({\u0275pipe:ye});var _o=ye({\u0275fac:ye}),Si=ye({__NG_ELEMENT_ID__:ye}),Xh=ye({__NG_ENV_ID__:ye});function Cn(t){return nu(t,"@Component"),t[Eo]||null}function Do(t){return nu(t,"@Directive"),t[So]||null}function tu(t){return nu(t,"@Pipe"),t[eu]||null}function nu(t,n){if(t==null)throw new _(-919,!1)}function ur(t){return typeof t=="string"?t:t==null?"":String(t)}var ng=ye({ngErrorCode:ye}),XE=ye({ngErrorMessage:ye}),QE=ye({ngTokenPath:ye});function iu(t,n){return ig("",-200,n)}function Ps(t,n){throw new _(-201,!1)}function ig(t,n,e){let i=new _(n,t);return i[ng]=n,i[XE]=t,e&&(i[QE]=e),i}function JE(t){return t[ng]}var Bd;function rg(){return Bd}function xt(t){let n=Bd;return Bd=t,n}function ru(t,n,e){let i=Os(t);if(i&&i.providedIn=="root")return i.value===void 0?i.value=i.factory():i.value;if(e&8)return null;if(n!==void 0)return n;Ps(t,"")}var mr=globalThis;var eS={},_i=eS,tS="__NG_DI_FLAG__",Hd=class{injector;constructor(n){this.injector=n}retrieve(n,e){let i=wi(e)||0;try{return this.injector.get(n,i&8?null:_i,i)}catch(r){if(er(r))return r;throw r}}};function nS(t,n=0){let e=Ga();if(e===void 0)throw new _(-203,!1);if(e===null)return ru(t,void 0,n);{let i=iS(n),r=e.retrieve(t,i);if(er(r)){if(i.optional)return null;throw r}return r}}function F(t,n=0){return(rg()||nS)(tt(t),n)}function m(t,n){return F(t,wi(n))}function wi(t){return typeof t>"u"||typeof t=="number"?t:0|(t.optional&&8)|(t.host&&1)|(t.self&&2)|(t.skipSelf&&4)}function iS(t){return{optional:!!(t&8),host:!!(t&1),self:!!(t&2),skipSelf:!!(t&4)}}function zd(t){let n=[];for(let e=0;e<t.length;e++){let i=tt(t[e]);if(Array.isArray(i)){if(i.length===0)throw new _(900,!1);let r,o=0;for(let a=0;a<i.length;a++){let s=i[a],c=rS(s);typeof c=="number"?c===-1?r=s.token:o|=c:r=s}n.push(F(r,o))}else n.push(F(i))}return n}function rS(t){return t[tS]}function Ci(t,n){let e=Object.hasOwn(t,_o);return e?t[_o]:null}function og(t,n,e){if(t.length!==n.length)return!1;for(let i=0;i<t.length;i++){let r=t[i],o=n[i];if(e&&(r=e(r),o=e(o)),o!==r)return!1}return!0}function ag(t){return t.flat(Number.POSITIVE_INFINITY)}function Ls(t,n){t.forEach(e=>Array.isArray(e)?Ls(e,n):n(e))}function ou(t,n,e){n>=t.length?t.push(e):t.splice(n,0,e)}function Io(t,n){return n>=t.length-1?t.pop():t.splice(n,1)[0]}function sg(t,n){let e=[];for(let i=0;i<t;i++)e.push(n);return e}function cg(t,n,e,i){let r=t.length;if(r==n)t.push(e,i);else if(r===1)t.push(i,t[0]),t[0]=e;else{for(r--,t.push(t[r-1],t[r]);r>n;){let o=r-2;t[r]=t[o],r--}t[n]=e,t[n+1]=i}}function Vs(t,n,e){let i=pr(t,n);return i>=0?t[i|1]=e:(i=~i,cg(t,i,n,e)),i}function js(t,n){let e=pr(t,n);if(e>=0)return t[e|1]}function pr(t,n){return oS(t,n,1)}function oS(t,n,e){let i=0,r=t.length>>e;for(;r!==i;){let o=i+(r-i>>1),a=t[o<<e];if(n===a)return o<<e;a>n?r=o:i=o+1}return~(r<<e)}var zn={},it=[],xn=new g(""),au=new g("",-1),su=new g(""),dr=class{get(n,e=_i){if(e===_i){let r=ig("",-201);throw r.name="\u0275NotFound",r}return e}};function sn(t){return{\u0275providers:t}}function lg(t){return sn([{provide:xn,multi:!0,useValue:t}])}function dg(...t){return{\u0275providers:Bs(!0,t),\u0275fromNgModule:!0}}function Bs(t,...n){let e=[],i=new Set,r,o=a=>{e.push(a)};return Ls(n,a=>{let s=a;Is(s,o,[],i)&&(r||=[],r.push(s))}),r!==void 0&&ug(r,o),e}function ug(t,n){for(let e=0;e<t.length;e++){let{ngModule:i,providers:r}=t[e];cu(r,o=>{n(o,i)})}}function Is(t,n,e,i){if(t=tt(t),!t)return!1;let r=null,o=jd(t),a=!o&&Cn(t);if(!o&&!a){let c=t.ngModule;if(o=jd(c),o)r=c;else return!1}else{if(a&&!a.standalone)return!1;r=t}let s=i.has(r);if(a){if(s)return!1;if(i.add(r),a.dependencies){let c=typeof a.dependencies=="function"?a.dependencies():a.dependencies;for(let l of c)Is(l,n,e,i)}}else if(o){if(o.imports!=null&&!s){i.add(r);let l;Ls(o.imports,d=>{Is(d,n,e,i)&&(l||=[],l.push(d))}),l!==void 0&&ug(l,n)}if(!s){let l=Ci(r)||(()=>new r);n({provide:r,useFactory:l,deps:it},r),n({provide:su,useValue:r,multi:!0},r),n({provide:xn,useValue:()=>F(r),multi:!0},r)}let c=o.providers;if(c!=null&&!s){let l=t;cu(c,d=>{n(d,l)})}}else return!1;return r!==t&&t.providers!==void 0}function cu(t,n){for(let e of t)Jd(e)&&(e=e.\u0275providers),Array.isArray(e)?cu(e,n):n(e)}var aS=ye({provide:String,useValue:ye});function mg(t){return t!==null&&typeof t=="object"&&aS in t}function sS(t){return!!(t&&t.useExisting)}function cS(t){return!!(t&&t.useFactory)}function xi(t){return typeof t=="function"}function pg(t){return!!t.useClass}var Mo=new g(""),Ss={},Qh={},Vd;function fr(){return Vd===void 0&&(Vd=new dr),Vd}var Oe=class{},Ei=class extends Oe{parent;source;scopes;records=new Map;_ngOnDestroyHooks=new Set;_onDestroyHooks=[];get destroyed(){return this._destroyed}_destroyed=!1;injectorDefTypes;constructor(n,e,i,r){super(),this.parent=e,this.source=i,this.scopes=r,$d(n,a=>this.processProvider(a)),this.records.set(au,cr(void 0,this)),r.has("environment")&&this.records.set(Oe,cr(void 0,this));let o=this.records.get(Mo);o!=null&&typeof o.value=="string"&&this.scopes.add(o.value),this.injectorDefTypes=new Set(this.get(su,it,{self:!0}))}retrieve(n,e){let i=wi(e)||0;try{return this.get(n,_i,i)}catch(r){if(er(r))return r;throw r}}destroy(){bo(this),this._destroyed=!0;let n=I(null);try{for(let i of this._ngOnDestroyHooks)i.ngOnDestroy();let e=this._onDestroyHooks;this._onDestroyHooks=[];for(let i of e)i()}finally{this.records.clear(),this._ngOnDestroyHooks.clear(),this.injectorDefTypes.clear(),I(n)}}onDestroy(n){return bo(this),this._onDestroyHooks.push(n),()=>this.removeOnDestroy(n)}runInContext(n){bo(this);let e=on(this),i=xt(void 0),r;try{return n()}finally{on(e),xt(i)}}get(n,e=_i,i){if(bo(this),Object.hasOwn(n,Xh))return n[Xh](this);let r=wi(i),o,a=on(this),s=xt(void 0);try{if(!(r&4)){let l=this.records.get(n);if(l===void 0){let d=pS(n)&&Os(n);d&&this.injectableDefInScope(d)?l=cr(Ud(n),Ss):l=null,this.records.set(n,l)}if(l!=null)return this.hydrate(n,l,r)}let c=r&2?fr():this.parent;return e=r&8&&e===_i?null:e,c.get(n,e)}catch(c){let l=JE(c);throw l===-200||l===-201?new _(l,null):c}finally{xt(s),on(a)}}resolveInjectorInitializers(){let n=I(null),e=on(this),i=xt(void 0),r;try{let o=this.get(xn,it,{self:!0});for(let a of o)a()}finally{on(e),xt(i),I(n)}}toString(){return"R3Injector[...]"}processProvider(n){n=tt(n);let e=xi(n)?n:tt(n&&n.provide),i=dS(n);if(!xi(n)&&n.multi===!0){let r=this.records.get(e);r||(r=cr(void 0,Ss,!0),r.factory=()=>zd(r.multi),this.records.set(e,r)),e=n,r.multi.push(n)}this.records.set(e,i)}hydrate(n,e,i){let r=I(null);try{if(e.value===Qh)throw iu("");return e.value===Ss&&(e.value=Qh,e.value=e.factory(void 0,i)),typeof e.value=="object"&&e.value&&mS(e.value)&&this._ngOnDestroyHooks.add(e.value),e.value}finally{I(r)}}injectableDefInScope(n){if(!n.providedIn)return!1;let e=tt(n.providedIn);return typeof e=="string"?e==="any"||this.scopes.has(e):this.injectorDefTypes.has(e)}removeOnDestroy(n){let e=this._onDestroyHooks.indexOf(n);e!==-1&&this._onDestroyHooks.splice(e,1)}};function Ud(t){let n=Os(t),e=n!==null?n.factory:Ci(t);if(e!==null)return e;if(t instanceof g)throw new _(-204,!1);if(t instanceof Function)return lS(t);throw new _(-204,!1)}function lS(t){if(t.length>0)throw new _(-204,!1);let e=ZE(t);return e!==null?()=>e.factory(t):()=>new t}function dS(t){if(mg(t))return cr(void 0,t.useValue);{let n=lu(t);return cr(n,Ss)}}function lu(t,n,e){let i;if(xi(t)){let r=tt(t);return Ci(r)||Ud(r)}else if(mg(t))i=()=>tt(t.useValue);else if(cS(t))i=()=>t.useFactory(...zd(t.deps||[]));else if(sS(t))i=(r,o)=>F(tt(t.useExisting),o!==void 0&&o&8?8:void 0);else{let r=tt(t&&(t.useClass||t.provide));if(uS(t))i=()=>new r(...zd(t.deps));else return Ci(r)||Ud(r)}return i}function bo(t){if(t.destroyed)throw new _(-205,!1)}function cr(t,n,e=!1){return{factory:t,value:n,multi:e?[]:void 0}}function uS(t){return!!t.deps}function mS(t){return t!==null&&typeof t=="object"&&typeof t.ngOnDestroy=="function"}function pS(t){return typeof t=="function"||typeof t=="object"&&t.ngMetadataName==="InjectionToken"}function $d(t,n){for(let e of t)Array.isArray(e)?$d(e,n):e&&Jd(e)?$d(e.\u0275providers,n):n(e)}function hr(t,n){let e;t instanceof Ei?(bo(t),e=t):e=new Hd(t);let i,r=on(e),o=xt(void 0);try{return n()}finally{on(r),xt(o)}}function fg(){return rg()!==void 0||Ga()!=null}var ct=0,M=1,P=2,Ee=3,Rt=4,Ue=5,ot=6,gr=7,De=8,gt=9,Xt=10,ce=11,vr=12,du=13,Un=14,Be=15,$n=16,Di=17,cn=18,No=19,uu=20,bn=21,Hs=22,_n=23,St=24,Ii=25,hg=26,yr=27,ue=28,gg=1,Qt=6,En=7,To=8,Mi=9,Se=10;function Ot(t){return Array.isArray(t)&&typeof t[gg]=="object"}function vt(t){return Array.isArray(t)&&t[gg]===!0}function mu(t){return(t.flags&4)!==0}function ln(t){return t.componentOffset>-1}function Ao(t){return(t.flags&1)===1}function Sn(t){return!!t.template}function Ni(t){return(t[P]&512)!==0}function Gn(t){return(t[P]&256)===256}var He=(function(t){return t[t.NONE=0]="NONE",t[t.HTML=1]="HTML",t[t.STYLE=2]="STYLE",t[t.SCRIPT=3]="SCRIPT",t[t.URL=4]="URL",t[t.RESOURCE_URL=5]="RESOURCE_URL",t[t.ATTRIBUTE_NO_BINDING=6]="ATTRIBUTE_NO_BINDING",t})(He||{});var pu="svg",vg="math";function $e(t){for(;Array.isArray(t);)t=t[ct];return t}function fu(t,n){return $e(n[t])}function Ft(t,n){return $e(n[t.index])}function br(t,n){return t.data[n]}function yg(t,n){return t[n]}function Pt(t,n){let e=n[t];return Ot(e)?e:e[ct]}function bg(t){return(t[P]&4)===4}function zs(t){return(t[P]&128)===128}function _g(t){return vt(t[Ee])}function Lt(t,n){return n==null?null:t[n]}function hu(t){t[Di]=0}function Us(t){t[P]&1024||(t[P]|=1024,zs(t)&&Ti(t))}function wg(t,n){for(;t>0;)n=n[Un],t--;return n}function ko(t){return!!(t[P]&5120||t[St]?.dirty)}function $s(t){t[Xt].changeDetectionScheduler?.notify(8),t[P]&64&&(t[P]|=1024),ko(t)&&Ti(t)}function Ti(t){t[Xt].changeDetectionScheduler?.notify(0);let n=wn(t);for(;n!==null&&!(n[P]&4096||(n[P]|=4096,!zs(n)));)n=wn(n)}function Gs(t,n){if(Gn(t))throw new _(911,!1);t[bn]===null&&(t[bn]=[]),t[bn].push(n)}function Cg(t,n){if(t[bn]===null)return;let e=t[bn].indexOf(n);e!==-1&&t[bn].splice(e,1)}function wn(t){let n=t[Ee];return vt(n)?n[Ee]:n}function gu(t){return t[gr]??=[]}function vu(t){return t.cleanup??=[]}function xg(t,n,e,i){let r=gu(n);r.push(e),t.firstCreatePass&&vu(t).push(i,r.length-1)}var G={lFrame:Pg(null),bindingsEnabled:!0,skipHydrationRootTNode:null};var Gd=!1;function Eg(){return G.lFrame.elementDepthCount}function Sg(){G.lFrame.elementDepthCount++}function yu(){G.lFrame.elementDepthCount--}function bu(){return G.bindingsEnabled}function Ws(){return G.skipHydrationRootTNode!==null}function _u(t){return G.skipHydrationRootTNode===t}function Dg(t){G.skipHydrationRootTNode=t}function wu(){G.skipHydrationRootTNode=null}function V(){return G.lFrame.lView}function Te(){return G.lFrame.tView}function Wn(t){return G.lFrame.contextLView=t,t[De]}function qn(t){return G.lFrame.contextLView=null,t}function Ge(){let t=Cu();for(;t!==null&&t.type===64;)t=t.parent;return t}function Cu(){return G.lFrame.currentTNode}function Ig(){let t=G.lFrame,n=t.currentTNode;return t.isParent?n:n.parent}function _r(t,n){let e=G.lFrame;e.currentTNode=t,e.isParent=n}function xu(){return G.lFrame.isParent}function Eu(){G.lFrame.isParent=!1}function Mg(){return G.lFrame.contextLView}function Su(){return Gd}function wo(t){let n=Gd;return Gd=t,n}function Ng(){return G.lFrame.bindingIndex}function Tg(t){return G.lFrame.bindingIndex=t}function Ai(){return G.lFrame.bindingIndex++}function qs(t){let n=G.lFrame,e=n.bindingIndex;return n.bindingIndex=n.bindingIndex+t,e}function Ag(){return G.lFrame.inI18n}function kg(t,n){let e=G.lFrame;e.bindingIndex=e.bindingRootIndex=t,Ys(n)}function Rg(){return G.lFrame.currentDirectiveIndex}function Ys(t){G.lFrame.currentDirectiveIndex=t}function Og(t){let n=G.lFrame.currentDirectiveIndex;return n===-1?null:t[n]}function Ks(){return G.lFrame.currentQueryIndex}function Ro(t){G.lFrame.currentQueryIndex=t}function fS(t){let n=t[M];return n.type===2?n.declTNode:n.type===1?t[Ue]:null}function Du(t,n,e){if(e&4){let r=n,o=t;for(;r=r.parent,r===null&&!(e&1);)if(r=fS(o),r===null||(o=o[Un],r.type&10))break;if(r===null)return!1;n=r,t=o}let i=G.lFrame=Fg();return i.currentTNode=n,i.lView=t,!0}function Zs(t){let n=Fg(),e=t[M];G.lFrame=n,n.currentTNode=e.firstChild,n.lView=t,n.tView=e,n.contextLView=t,n.bindingIndex=e.bindingStartIndex,n.inI18n=!1}function Fg(){let t=G.lFrame,n=t===null?null:t.child;return n===null?Pg(t):n}function Pg(t){let n={currentTNode:null,isParent:!0,lView:null,tView:null,selectedIndex:-1,contextLView:null,elementDepthCount:0,currentNamespace:null,currentDirectiveIndex:-1,bindingRootIndex:-1,bindingIndex:-1,currentQueryIndex:0,parent:t,child:null,inI18n:!1};return t!==null&&(t.child=n),n}function Lg(){let t=G.lFrame;return G.lFrame=t.parent,t.currentTNode=null,t.lView=null,t}var Iu=Lg;function Xs(){let t=Lg();t.isParent=!0,t.tView=null,t.selectedIndex=-1,t.contextLView=null,t.elementDepthCount=0,t.currentDirectiveIndex=-1,t.currentNamespace=null,t.bindingRootIndex=-1,t.bindingIndex=-1,t.currentQueryIndex=0}function Vg(t){return(G.lFrame.contextLView=wg(t,G.lFrame.contextLView))[De]}function dn(){return G.lFrame.selectedIndex}function Yn(t){G.lFrame.selectedIndex=t}function Qs(){let t=G.lFrame;return br(t.tView,t.selectedIndex)}function Js(){G.lFrame.currentNamespace=pu}function ec(){return G.lFrame.currentNamespace}var jg=!0;function tc(){return jg}function Dn(t){jg=t}function Mu(){let t,n;return{promise:new Promise((i,r)=>{t=i,n=r}),resolve:t,reject:n}}function Wd(t,n=null,e=null,i){let r=Bg(t,n,e,i);return r.resolveInjectorInitializers(),r}function Bg(t,n=null,e=null,i,r=new Set){let o=[e||it,dg(t)],a;return new Ei(o,n||fr(),a||null,r)}var B=class t{static THROW_IF_NOT_FOUND=_i;static NULL=new dr;static create(n,e){if(Array.isArray(n))return Wd({name:""},e,n,"");{let i=n.name??"";return Wd({name:i},n.parent,n.providers,i)}}static \u0275prov=Z({token:t,providedIn:"any",factory:()=>F(au)});static __NG_ELEMENT_ID__=-1},D=new g(""),Ne=class{static __NG_ELEMENT_ID__=hS;static __NG_ENV_ID__=n=>n},Ms=class extends Ne{_lView;constructor(n){super(),this._lView=n}get destroyed(){return Gn(this._lView)}onDestroy(n){let e=this._lView;return Gs(e,n),()=>Cg(e,n)}};function hS(){return new Ms(V())}var Hg=!1,zg=new g(""),Kn=(()=>{class t{taskId=0;pendingTasks=new Set;destroyed=!1;pendingTask=new gi(!1);debugTaskTracker=m(zg,{optional:!0});get hasPendingTasks(){return this.destroyed?!1:this.pendingTask.value}get hasPendingTasksObservable(){return this.destroyed?new $(e=>{e.next(!1),e.complete()}):this.pendingTask}add(){!this.hasPendingTasks&&!this.destroyed&&this.pendingTask.next(!0);let e=this.taskId++;return this.pendingTasks.add(e),this.debugTaskTracker?.add(e),e}has(e){return this.pendingTasks.has(e)}remove(e){this.pendingTasks.delete(e),this.debugTaskTracker?.remove(e),this.pendingTasks.size===0&&this.hasPendingTasks&&this.pendingTask.next(!1)}ngOnDestroy(){this.pendingTasks.clear(),this.hasPendingTasks&&this.pendingTask.next(!1),this.destroyed=!0,this.pendingTask.unsubscribe()}static \u0275prov=Z({token:t,providedIn:"root",factory:()=>new t})}return t})(),qd=class extends x{__isAsync;destroyRef=void 0;pendingTasks=void 0;constructor(n=!1){super(),this.__isAsync=n,fg()&&(this.destroyRef=m(Ne,{optional:!0})??void 0,this.pendingTasks=m(Kn,{optional:!0})??void 0)}emit(n){let e=I(null);try{super.next(n)}finally{I(e)}}subscribe(n,e,i){let r=n,o=e||(()=>null),a=i;if(n&&typeof n=="object"){let c=n;r=c.next?.bind(c),o=c.error?.bind(c),a=c.complete?.bind(c)}this.__isAsync&&(o=this.wrapInTimeout(o),r&&(r=this.wrapInTimeout(r)),a&&(a=this.wrapInTimeout(a)));let s=super.subscribe({next:r,error:o,complete:a});return n instanceof ge&&n.add(s),s}wrapInTimeout(n){return e=>{let i=this.pendingTasks?.add();setTimeout(()=>{try{n(e)}finally{i!==void 0&&this.pendingTasks?.remove(i)}})}}},_e=qd;function Ns(...t){}function Nu(t){let n,e;function i(){t=Ns;try{e!==void 0&&typeof cancelAnimationFrame=="function"&&cancelAnimationFrame(e),n!==void 0&&clearTimeout(n)}catch{}}return n=setTimeout(()=>{t(),i()}),typeof requestAnimationFrame=="function"&&(e=requestAnimationFrame(()=>{t(),i()})),()=>i()}function Ug(t){return queueMicrotask(()=>t()),()=>{t=Ns}}var $g="isAngularZone",k=class t{hasPendingMacrotasks=!1;hasPendingMicrotasks=!1;isStable=!0;onUnstable=new _e(!1);onMicrotaskEmpty=new _e(!1);onStable=new _e(!1);onError=new _e(!1);constructor(n){let{enableLongStackTrace:e=!1,shouldCoalesceEventChangeDetection:i=!1,shouldCoalesceRunChangeDetection:r=!1,scheduleInRootZone:o=Hg}=n;if(typeof Zone>"u")throw new _(908,!1);Zone.assertZonePatched();let a=this;a._nesting=0,a._outer=a._inner=Zone.current,Zone.TaskTrackingZoneSpec&&(a._inner=a._inner.fork(new Zone.TaskTrackingZoneSpec)),e&&Zone.longStackTraceZoneSpec&&(a._inner=a._inner.fork(Zone.longStackTraceZoneSpec)),a.shouldCoalesceEventChangeDetection=!r&&i,a.shouldCoalesceRunChangeDetection=r,a.callbackScheduled=!1,a.scheduleInRootZone=o,yS(a)}static isInAngularZone(){return typeof Zone<"u"&&Zone.current.get($g)===!0}static assertInAngularZone(){if(!t.isInAngularZone())throw new _(909,!1)}static assertNotInAngularZone(){if(t.isInAngularZone())throw new _(909,!1)}run(n,e,i){return this._inner.run(n,e,i)}runTask(n,e,i,r){let o=this._inner,a=o.scheduleEventTask("NgZoneEvent: "+r,n,gS,Ns,Ns);try{return o.runTask(a,e,i)}finally{o.cancelTask(a)}}runGuarded(n,e,i){return this._inner.runGuarded(n,e,i)}runOutsideAngular(n){return this._outer.run(n)}},gS={};function Tu(t){if(t._nesting==0&&!t.hasPendingMicrotasks&&!t.isStable)try{t._nesting++,t.onMicrotaskEmpty.emit(null)}finally{if(t._nesting--,!t.hasPendingMicrotasks)try{t.runOutsideAngular(()=>t.onStable.emit(null))}finally{t.isStable=!0}}}function vS(t){if(t.isCheckStableRunning||t.callbackScheduled)return;t.callbackScheduled=!0;function n(){Nu(()=>{t.callbackScheduled=!1,Yd(t),t.isCheckStableRunning=!0,Tu(t),t.isCheckStableRunning=!1})}t.scheduleInRootZone?Zone.root.run(()=>{n()}):t._outer.run(()=>{n()}),Yd(t)}function yS(t){let n=()=>{vS(t)};t._inner=t._inner.fork({name:"angular",properties:{[$g]:!0},onInvokeTask:(e,i,r,o,a,s)=>{if(bS(s))return e.invokeTask(r,o,a,s);try{return Jh(t),e.invokeTask(r,o,a,s)}finally{(t.shouldCoalesceEventChangeDetection&&o.type==="eventTask"||t.shouldCoalesceRunChangeDetection)&&n(),eg(t)}},onInvoke:(e,i,r,o,a,s,c)=>{try{return Jh(t),e.invoke(r,o,a,s,c)}finally{t.shouldCoalesceRunChangeDetection&&!t.callbackScheduled&&!_S(s)&&n(),eg(t)}},onHasTask:(e,i,r,o)=>{e.hasTask(r,o),i===r&&(o.change=="microTask"?(t._hasPendingMicrotasks=o.microTask,Yd(t),Tu(t)):o.change=="macroTask"&&(t.hasPendingMacrotasks=o.macroTask))},onHandleError:(e,i,r,o)=>(e.handleError(r,o),t.runOutsideAngular(()=>t.onError.emit(o)),!1)})}function Yd(t){t._hasPendingMicrotasks||(t.shouldCoalesceEventChangeDetection||t.shouldCoalesceRunChangeDetection)&&t.callbackScheduled===!0?t.hasPendingMicrotasks=!0:t.hasPendingMicrotasks=!1}function Jh(t){t._nesting++,t.isStable&&(t.isStable=!1,t.onUnstable.emit(null))}function eg(t){t._nesting--,Tu(t)}var Co=class{hasPendingMicrotasks=!1;hasPendingMacrotasks=!1;isStable=!0;onUnstable=new _e;onMicrotaskEmpty=new _e;onStable=new _e;onError=new _e;run(n,e,i){return n.apply(e,i)}runGuarded(n,e,i){return n.apply(e,i)}runOutsideAngular(n){return n()}runTask(n,e,i,r){return n.apply(e,i)}};function bS(t){return Gg(t,"__ignore_ng_zone__")}function _S(t){return Gg(t,"__scheduler_tick__")}function Gg(t,n){return!Array.isArray(t)||t.length!==1?!1:t[0]?.data?.[n]===!0}var rt=class{_console=console;handleError(n){this._console.error("ERROR",n)}};function Wg(t){return qg(t)?t:new Kd(t)}function qg(t){return t instanceof Error||typeof t=="object"&&t!==null&&typeof t.name=="string"&&typeof t.message=="string"}var Kd=class extends Error{constructor(n){super(String(n),{cause:n}),this.name="ErrorBoundaryWrappedError"}},In=new g("",{factory:()=>{let t=m(k),n=m(Oe),e=!1,i;return r=>{t.runOutsideAngular(()=>{n.destroyed&&!i?e?console.error("ERROR",r):setTimeout(()=>{throw r}):(i??=n.get(rt),i.handleError(r))})}}}),Yg={provide:xn,useValue:()=>{let t=m(rt,{optional:!0})},multi:!0},wS=new g("",{factory:()=>{let t=m(D).defaultView;if(!t)return;let n=m(In),e=o=>{n(o.reason),o.preventDefault()},i=o=>{o.error?n(o.error):n(new Error(o.message,{cause:o})),o.preventDefault()},r=()=>{t.addEventListener("unhandledrejection",e),t.addEventListener("error",i)};typeof Zone<"u"?Zone.root.run(r):r(),m(Ne).onDestroy(()=>{t.removeEventListener("error",i),t.removeEventListener("unhandledrejection",e)})}});function Au(){return sn([lg(()=>{m(wS)})])}function be(t,n){let[e,i,r]=Cd(t,n?.equal),o=e,a=o[ze];return o.set=i,o.update=r,o.asReadonly=ku.bind(o),o}function ku(){let t=this[ze];if(t.readonlyFn===void 0){let n=()=>this();n[ze]=t,t.readonlyFn=n}return t.readonlyFn}var lt=new g("",{factory:()=>CS}),CS="ng";var nc=new g(""),ki=new g("",{providedIn:"platform",factory:()=>"unknown"}),Oo=new g(""),Zn=new g("",{factory:()=>m(D).body?.querySelector("[ngCspNonce]")?.getAttribute("ngCspNonce")||null});function xo(){return Object.create(null)}var Xn=(()=>{class t{static \u0275prov=Z({token:t,providedIn:"root",factory:()=>{let e=new t;return e.store=Kg(m(D),m(lt)),e}});store=xo();onSerializeCallbacks=xo();get(e,i){if(!Object.hasOwn(this.store,e))return i;let r=this.store[e];return r!==void 0?r:i}set(e,i){this.store[e]=i}remove(e){delete this.store[e]}hasKey(e){return Object.hasOwn(this.store,e)}get isEmpty(){return Object.keys(this.store).length===0}onSerialize(e,i){this.onSerializeCallbacks[e]=i}toJson(){for(let e in this.onSerializeCallbacks)if(Object.hasOwn(this.onSerializeCallbacks,e))try{this.store[e]=this.onSerializeCallbacks[e]()}catch(i){console.warn("Exception in onSerialize callback: ",i)}return JSON.stringify(this.store).replace(/</g,"\\u003C").replace(/\//g,"\\u002F")}}return t})();function Kg(t,n){let e=t.getElementById(n+"-state");if(e?.tagName==="SCRIPT"&&e.textContent)try{return Object.assign(xo(),JSON.parse(e.textContent))}catch(i){console.warn("Exception while restoring TransferState for app "+n,i)}return xo()}var wr=(()=>{class t{view;node;constructor(e,i){this.view=e,this.node=i}static __NG_ELEMENT_ID__=xS}return t})();function xS(){return new wr(V(),Ge())}var Kt=class{},Fo=new g("",{factory:()=>!0});var Ru=new g(""),ic=(()=>{class t{static \u0275prov=Z({token:t,providedIn:"root",factory:()=>new Zd})}return t})(),Zd=class{dirtyEffectCount=0;queues=new Map;add(n){this.enqueue(n),this.schedule(n)}schedule(n){n.dirty&&this.dirtyEffectCount++}remove(n){let e=n.zone,i=this.queues.get(e);i.has(n)&&(i.delete(n),n.dirty&&this.dirtyEffectCount--)}enqueue(n){let e=n.zone;this.queues.has(e)||this.queues.set(e,new Set);let i=this.queues.get(e);i.has(n)||i.add(n)}flush(){for(;this.dirtyEffectCount>0;){let n=!1;for(let[e,i]of this.queues)e===null?n||=this.flushQueue(i):n||=e.run(()=>this.flushQueue(i));n||(this.dirtyEffectCount=0)}}flushQueue(n){let e=!1;for(let i of n)i.dirty&&(this.dirtyEffectCount--,e=!0,i.run());return e}},Ts=class{constructor(n){this[ze]=n}destroy(){this[ze].destroy()}};function Vt(t,n){let e=n?.injector??m(B),i=n?.manualCleanup!==!0?e.get(Ne):null,r,o=e.get(wr,null,{optional:!0}),a=e.get(Kt);return o!==null?(r=Xg(o.view,a,t),i instanceof Ms&&i._lView===o.view&&(i=null)):r=DS(t,e.get(ic),a),r.injector=e,i!==null&&(r.onDestroyFns=[i.onDestroy(()=>r.destroy())]),new Ts(r)}var Zg=te(E({},Ed),{cleanupFns:void 0,zone:null,onDestroyFns:null,run(){let t=wo(!1);try{Sd(this)}finally{wo(t)}},cleanup(){if(!this.cleanupFns?.length)return;let t=I(null);try{for(;this.cleanupFns.length;)this.cleanupFns.pop()()}finally{this.cleanupFns=[],I(t)}}}),ES=te(E({},Zg),{consumerMarkedDirty(){this.scheduler.schedule(this),this.notifier.notify(12)},destroy(){if(Hn(this),this.onDestroyFns!==null)for(let t of this.onDestroyFns)t();this.cleanup(),this.scheduler.remove(this)}}),SS=te(E({},Zg),{consumerMarkedDirty(){this.view[P]|=4096,Ti(this.view),this.notifier.notify(13)},destroy(){if(Hn(this),this.onDestroyFns!==null)for(let t of this.onDestroyFns)t();this.cleanup(),this.view[_n]?.delete(this)}});function Xg(t,n,e){let i=Object.create(SS);return i.view=t,i.zone=typeof Zone<"u"?Zone.current:null,i.notifier=n,i.userFn=e,i.fn=Qg(i,e),t[_n]??=new Set,t[_n].add(i),i.consumerMarkedDirty(i),i}function DS(t,n,e){let i=Object.create(ES);return i.userFn=t,i.fn=Qg(i,t),i.scheduler=n,i.notifier=e,i.zone=typeof Zone<"u"?Zone.current:null,i.scheduler.add(i),i.notifier.notify(12),i}function Qg(t,n){return()=>{n(e=>(t.cleanupFns??=[]).push(e))}}function Dt(t){return typeof t=="function"&&t[ze]!==void 0}var Cr=(()=>{class t{internalPendingTasks=m(Kn);scheduler=m(Kt);errorHandler=m(In);destroyRef=m(Ne);add(){let e=this.internalPendingTasks.add();return()=>{this.internalPendingTasks.has(e)&&(this.scheduler.notify(11),this.internalPendingTasks.remove(e))}}run(e){let i=this.add();try{e().catch(r=>{this.destroyRef.destroyed||this.errorHandler(r)}).finally(i)}catch(r){this.destroyRef.destroyed||this.errorHandler(r),i()}}static \u0275prov=Z({token:t,providedIn:"root",factory:()=>new t})}return t})();var xr={JSACTION:"jsaction"};var Rm=Symbol("InputSignalNode#UNSET"),Uv=te(E({},Ji),{transformFn:void 0,applyValueToInputSignal(t,n){mi(t,n)}});function qo(t){return{toString:t}.toString()}var ne=(function(t){return t[t.TemplateCreateStart=0]="TemplateCreateStart",t[t.TemplateCreateEnd=1]="TemplateCreateEnd",t[t.TemplateUpdateStart=2]="TemplateUpdateStart",t[t.TemplateUpdateEnd=3]="TemplateUpdateEnd",t[t.LifecycleHookStart=4]="LifecycleHookStart",t[t.LifecycleHookEnd=5]="LifecycleHookEnd",t[t.OutputStart=6]="OutputStart",t[t.OutputEnd=7]="OutputEnd",t[t.BootstrapApplicationStart=8]="BootstrapApplicationStart",t[t.BootstrapApplicationEnd=9]="BootstrapApplicationEnd",t[t.BootstrapComponentStart=10]="BootstrapComponentStart",t[t.BootstrapComponentEnd=11]="BootstrapComponentEnd",t[t.ChangeDetectionStart=12]="ChangeDetectionStart",t[t.ChangeDetectionEnd=13]="ChangeDetectionEnd",t[t.ChangeDetectionSyncStart=14]="ChangeDetectionSyncStart",t[t.ChangeDetectionSyncEnd=15]="ChangeDetectionSyncEnd",t[t.AfterRenderHooksStart=16]="AfterRenderHooksStart",t[t.AfterRenderHooksEnd=17]="AfterRenderHooksEnd",t[t.ComponentStart=18]="ComponentStart",t[t.ComponentEnd=19]="ComponentEnd",t[t.DeferBlockStateStart=20]="DeferBlockStateStart",t[t.DeferBlockStateEnd=21]="DeferBlockStateEnd",t[t.DynamicComponentStart=22]="DynamicComponentStart",t[t.DynamicComponentEnd=23]="DynamicComponentEnd",t[t.HostBindingsUpdateStart=24]="HostBindingsUpdateStart",t[t.HostBindingsUpdateEnd=25]="HostBindingsUpdateEnd",t})(ne||{}),fc=class{previousValue;currentValue;firstChange;constructor(n,e,i){this.previousValue=n,this.currentValue=e,this.firstChange=i}isFirstChange(){return this.firstChange}};function $v(t,n,e,i){n!==null?n.applyValueToInputSignal(n,i):t[e]=i}var Gv=null,Bt=(()=>{Gv=Jg;let t=()=>Jg;return t.ngInherit=!0,t})();function VS(){return Gv}function Jg(t){return t.type.prototype.ngOnChanges&&(t.setInput=BS),jS}function jS(){let t=Wv(this),n=t?.current;if(n){let e=t.previous;if(e===zn)t.previous=n;else for(let i in n)e[i]=n[i];t.current=null,this.ngOnChanges(n)}}function BS(t,n,e,i,r){let o=this.declaredInputs[i],a=Wv(t)||HS(t,{previous:zn,current:null}),s=a.current||(a.current={}),c=a.previous,l=c[o];s[o]=new fc(l&&l.currentValue,e,c===zn),$v(t,n,r,e)}var qu="__ngSimpleChanges__";function Wv(t){return Object.hasOwn(t,qu)&&t[qu]||null}function HS(t,n){return t[qu]=n}var ev=[];var se=function(t,n=null,e){for(let i=0;i<ev.length;i++){let r=ev[i];r(t,n,e)}};function zS(t,n,e){let{ngOnChanges:i,ngOnInit:r,ngDoCheck:o}=n.type.prototype;if(i){let a=VS()(n);(e.preOrderHooks??=[]).push(t,a),(e.preOrderCheckHooks??=[]).push(t,a)}r&&(e.preOrderHooks??=[]).push(0-t,r),o&&((e.preOrderHooks??=[]).push(t,o),(e.preOrderCheckHooks??=[]).push(t,o))}function qv(t,n){for(let e=n.directiveStart,i=n.directiveEnd;e<i;e++){let o=t.data[e].type.prototype,{ngAfterContentInit:a,ngAfterContentChecked:s,ngAfterViewInit:c,ngAfterViewChecked:l,ngOnDestroy:d}=o;a&&(t.contentHooks??=[]).push(-e,a),s&&((t.contentHooks??=[]).push(e,s),(t.contentCheckHooks??=[]).push(e,s)),c&&(t.viewHooks??=[]).push(-e,c),l&&((t.viewHooks??=[]).push(e,l),(t.viewCheckHooks??=[]).push(e,l)),d!=null&&(t.destroyHooks??=[]).push(e,d)}}function sc(t,n,e){Yv(t,n,3,e)}function cc(t,n,e,i){(t[P]&3)===e&&Yv(t,n,e,i)}function Ou(t,n){let e=t[P];(e&3)===n&&(e&=8191,e+=1,t[P]=e)}function Yv(t,n,e,i){let r=i!==void 0?t[Di]&65535:0,o=i??-1,a=n.length-1,s=0;for(let c=r;c<a;c++)if(typeof n[c+1]=="number"){if(s=n[c],i!=null&&s>=i)break}else n[c]<0&&(t[Di]+=65536),(s<o||o==-1)&&(US(t,e,n,c),t[Di]=(t[Di]&4294901760)+c+2),c++}function tv(t,n){se(ne.LifecycleHookStart,t,n);let e=I(null);try{n.call(t)}finally{I(e),se(ne.LifecycleHookEnd,t,n)}}function US(t,n,e,i){let r=e[i]<0,o=e[i+1],a=r?-e[i]:e[i],s=t[a];r?t[P]>>13<t[Di]>>16&&(t[P]&3)===n&&(t[P]+=8192,tv(s,o)):tv(s,o)}var Dr=-1,Pi=class{factory;name;injectImpl;resolving=!1;canSeeViewProviders;multi;componentProviders;index;providerFactory;constructor(n,e,i,r){this.factory=n,this.name=r,this.canSeeViewProviders=e,this.injectImpl=i}};function $S(t){return(t.flags&8)!==0}function GS(t){return(t.flags&16)!==0}function WS(t,n,e){let i=0;for(;i<e.length;){let r=e[i];if(typeof r=="number"){if(r!==0)break;i++;let o=e[i++],a=e[i++],s=e[i++];t.setAttribute(n,a,s,o)}else{let o=r,a=e[++i];qS(o)?t.setProperty(n,o,a):t.setAttribute(n,o,a),i++}}return i}function Kv(t){return t===3||t===4||t===6}function qS(t){return t.charCodeAt(0)===64}function Mr(t,n){if(!(n===null||n.length===0))if(t===null||t.length===0)t=n.slice();else{let e=-1;for(let i=0;i<n.length;i++){let r=n[i];typeof r=="number"?e=r:e===0||(e===-1||e===2?nv(t,e,r,null,n[++i]):nv(t,e,r,null,null))}}return t}function nv(t,n,e,i,r){let o=0,a=t.length;if(n===-1)a=-1;else for(;o<t.length;){let s=t[o++];if(typeof s=="number"){if(s===n){a=-1;break}else if(s>n){a=o-1;break}}}for(;o<t.length;){let s=t[o];if(typeof s=="number")break;if(s===e){r!==null&&(t[o+1]=r);return}o++,r!==null&&o++}a!==-1&&(t.splice(a,0,n),o=a+1),t.splice(o++,0,e),r!==null&&t.splice(o++,0,r)}function Zv(t){return t!==Dr}function hc(t){return t&32767}function YS(t){return t>>16}function gc(t,n){let e=YS(t),i=n;for(;e>0;)i=i[Un],e--;return i}var Yu=!0;function iv(t){let n=Yu;return Yu=t,n}var KS=256,Xv=KS-1,Qv=5,ZS=0,un={};function XS(t,n,e){let i;typeof e=="string"?i=e.charCodeAt(0)||0:Object.hasOwn(e,Si)&&(i=e[Si]),i==null&&(i=e[Si]=ZS++);let r=i&Xv,o=1<<r;n.data[t+(r>>Qv)]|=o}function vc(t,n){let e=Jv(t,n);if(e!==-1)return e;let i=n[M];i.firstCreatePass&&(t.injectorIndex=n.length,Fu(i.data,t),Fu(n,null),Fu(i.blueprint,null));let r=Om(t,n),o=t.injectorIndex;if(Zv(r)){let a=hc(r),s=gc(r,n),c=s[M].data;for(let l=0;l<8;l++)n[o+l]=s[a+l]|c[a+l]}return n[o+8]=r,o}function Fu(t,n){t.push(0,0,0,0,0,0,0,0,n)}function Jv(t,n){return t.injectorIndex===-1||t.parent&&t.parent.injectorIndex===t.injectorIndex||n[t.injectorIndex+8]===null?-1:t.injectorIndex}function Om(t,n){if(t.parent&&t.parent.injectorIndex!==-1)return t.parent.injectorIndex;let e=0,i=null,r=n;for(;r!==null;){if(i=ry(r),i===null)return Dr;if(e++,r=r[Un],i.injectorIndex!==-1)return i.injectorIndex|e<<16}return Dr}function Ku(t,n,e){XS(t,n,e)}function QS(t,n){if(n==="class")return t.classes;if(n==="style")return t.styles;let e=t.attrs;if(e){let i=e.length,r=0;for(;r<i;){let o=e[r];if(Kv(o))break;if(o===0)r=r+2;else if(typeof o=="number")for(r++;r<i&&typeof e[r]=="string";)r++;else{if(o===n)return e[r+1];r=r+2}}}return null}function ey(t,n,e){if(e&8||t!==void 0)return t;Ps(n,"NodeInjector")}function ty(t,n,e,i){if(e&8&&i===void 0&&(i=null),(e&3)===0){let r=t[gt],o=xt(void 0);try{return r?r.get(n,i,e&8):ru(n,i,e&8)}finally{xt(o)}}return ey(i,n,e)}function ny(t,n,e,i=0,r){if(t!==null){if(n[P]&2048&&!(i&2)){let a=nD(t,n,e,i,un);if(a!==un)return a}let o=iy(t,n,e,i,un);if(o!==un)return o}return ty(n,e,i,r)}function iy(t,n,e,i,r){let o=eD(e);if(typeof o=="function"){if(!Du(n,t,i))return i&1?ey(r,e,i):ty(n,e,i,r);try{let a;if(a=o(i),a==null&&!(i&8))Ps(e);else return a}finally{Iu()}}else if(typeof o=="number"){let a=null,s=Jv(t,n),c=Dr,l=i&1?n[Be][Ue]:null;for((s===-1||i&4)&&(c=s===-1?Om(t,n):n[s+8],c===Dr||!ov(i,!1)?s=-1:(a=n[M],s=hc(c),n=gc(c,n)));s!==-1;){let d=n[M];if(rv(o,s,d.data)){let u=JS(s,n,e,a,i,l);if(u!==un)return u}c=n[s+8],c!==Dr&&ov(i,n[M].data[s+8]===l)&&rv(o,s,n)?(a=d,s=hc(c),n=gc(c,n)):s=-1}}return r}function JS(t,n,e,i,r,o){let a=n[M],s=a.data[t+8],c=i==null?ln(s)&&Yu:i!=a&&(s.type&3)!==0,l=r&1&&o===s,d=lc(s,a,e,c,l);return d!==null?Vo(n,a,d,s,r):un}function lc(t,n,e,i,r){let o=t.providerIndexes,a=n.data,s=o&1048575,c=t.directiveStart,l=t.directiveEnd,d=o>>20,u=i?s:s+d,f=r?s+d:l;for(let p=u;p<f;p++){let h=a[p];if(p<c&&e===h||p>=c&&h.type===e)return p}if(r){let p=a[c];if(p&&Sn(p)&&p.type===e)return c}return null}function Vo(t,n,e,i,r){let o=t[e],a=n.data;if(o instanceof Pi){let s=o;if(s.resolving)throw iu("");let c=iv(s.canSeeViewProviders);s.resolving=!0;let l=a[e].type||a[e],d,u=s.injectImpl?xt(s.injectImpl):null,f=Du(t,i,0),p=I(null);try{o=t[e]=s.factory(void 0,r,a,t,i),n.firstCreatePass&&e>=i.directiveStart&&zS(e,a[e],n)}finally{I(p),u!==null&&xt(u),iv(c),s.resolving=!1,Iu()}}return o}function eD(t){if(typeof t=="string")return t.charCodeAt(0)||0;let n=Object.hasOwn(t,Si)?t[Si]:void 0;return typeof n=="number"?n>=0?n&Xv:tD:n}function rv(t,n,e){let i=1<<t;return!!(e[n+(t>>Qv)]&i)}function ov(t,n){return!(t&2)&&!(t&1&&n)}var Mn=class{_tNode;_lView;constructor(n,e){this._tNode=n,this._lView=e}get(n,e,i){return ny(this._tNode,this._lView,n,wi(i),e)}};function tD(){return new Mn(Ge(),V())}function Mt(t){return qo(()=>{let n=t.prototype.constructor,e=n[_o]||Zu(n),i=Object.prototype,r=Object.getPrototypeOf(t.prototype).constructor;for(;r&&r!==i;){let o=r[_o]||Zu(r);if(o&&o!==e)return o;r=Object.getPrototypeOf(r)}return o=>new o})}function Zu(t){return Qd(t)?()=>{let n=Zu(tt(t));return n&&n()}:Ci(t)}function nD(t,n,e,i,r){let o=t,a=n,s=i&1?n[Be][Ue]:null;for(;o!==null&&a!==null&&a[P]&2048&&!Ni(a);){let c=iy(o,a,e,i|2,un);if(c!==un)return c;if(i&=-5,i&1&&o===s)return r;let l=o.parent;if(!l){let d=a[uu];if(d){let u=d.get(e,un,i);if(u!==un)return u}l=ry(a),a=a[Un]}o=l}return r}function ry(t){let n=t[M],e=n.type;return e===2?n.declTNode:e===1?t[Ue]:null}function Fm(t){return QS(Ge(),t)}function R(t){return{token:t.token,providedIn:t.autoProvided===!1?null:"root",factory:t.factory,value:void 0}}function iD(){return kr(Ge(),V())}function kr(t,n){return new H(Ft(t,n))}var H=(()=>{class t{nativeElement;constructor(e){this.nativeElement=e}static __NG_ELEMENT_ID__=iD}return t})();function oy(t){return t instanceof H?t.nativeElement:t}function rD(){return this._results[Symbol.iterator]()}var Nn=class{_emitDistinctChangesOnly;dirty=!0;_onDirty=void 0;_results=[];_changesDetected=!1;_changes=void 0;length=0;first=void 0;last=void 0;get changes(){return this._changes??=new x}constructor(n=!1){this._emitDistinctChangesOnly=n}get(n){return this._results[n]}map(n){return this._results.map(n)}filter(n){return this._results.filter(n)}find(n){return this._results.find(n)}reduce(n,e){return this._results.reduce(n,e)}forEach(n){this._results.forEach(n)}some(n){return this._results.some(n)}toArray(){return this._results.slice()}toString(){return this._results.toString()}reset(n,e){this.dirty=!1;let i=ag(n);(this._changesDetected=!og(this._results,i,e))&&(this._results=i,this.length=i.length,this.last=i[this.length-1],this.first=i[0])}notifyOnChanges(){this._changes!==void 0&&(this._changesDetected||!this._emitDistinctChangesOnly)&&this._changes.next(this)}onDirty(n){this._onDirty=n}setDirty(){this.dirty=!0,this._onDirty?.()}destroy(){this._changes!==void 0&&(this._changes.complete(),this._changes.unsubscribe())}[Symbol.iterator]=rD},oD=/(^-?|--!?)>|<(?=!--|!-$)/g,aD=/(<|>)/g,sD="\u200B$1\u200B";function cD(t){return t.replace(oD,n=>n.replace(aD,sD))}function ji(t){let n=t.nextSibling;if(n&&t!==n.previousSibling)throw Pm(n);return n}function Ic(t){let n=t.firstChild;if(n&&(n.parentNode!==t||n.previousSibling!==null))throw Pm(n);return n}function av(t){let n=t.nodeName;return typeof n=="string"?n:"FORM"}function Pm(t){return new Error(`Action failed because the element is clobbered: ${t.outerHTML}`)}var ay="ngSkipHydration",lD="ngskiphydration";function sy(t){let n=t.mergedAttrs;if(n===null)return!1;for(let e=0;e<n.length;e+=2){let i=n[e];if(typeof i=="number")return!1;if(typeof i=="string"&&i.toLowerCase()===lD)return!0}return!1}function cy(t){if(typeof t.hasAttribute!="function")throw Pm(t.hasAttribute);return t.hasAttribute(ay)}function yc(t){return(t.flags&128)===128}function ly(t){if(yc(t))return!0;let n=t.parent;for(;n;){if(yc(t)||sy(n))return!0;n=n.parent}return!1}var Lm=(function(t){return t[t.OnPush=0]="OnPush",t[t.Eager=1]="Eager",t[t.Default=1]="Default",t})(Lm||{}),dy=new Map,dD=0;function uD(){return dD++}function mD(t){dy.set(t[No],t)}function Xu(t){dy.delete(t[No])}var sv="__ngContext__";function Nr(t,n){Ot(n)?(t[sv]=n[No],mD(n)):t[sv]=n}function uy(t){return py(t[vr])}function my(t){return py(t[Rt])}function py(t){for(;t!==null&&!vt(t);)t=t[Rt];return t}var Qu;function Vm(t){Qu=t}function jm(){if(Qu!==void 0)return Qu;if(typeof document<"u")return document;throw new _(210,!1)}var fy="h",hy="b",pD="f",fD="n",gy="e",vy="t",Mc="c",Bm="x",jo="r",yy="i",by="n",Hm="d";var _y="di",wy="s",Cy="p";var Yo=new g(""),xy=!1,zm=new g("",{factory:()=>xy});var Um=new g(""),Ey=!1,Sy=new g("",{factory:()=>[]}),$m=new g(""),Gm=new g("",{factory:()=>new Map});var Ko="ngb";var Dy=(t,n,e)=>{let i=t,r=i.__jsaction_fns??new Map,o=r.get(n)??[];o.push(e),r.set(n,o),i.__jsaction_fns=r},Iy=(t,n)=>{let e=t,i=e.getAttribute(Ko)??"",r=n.get(i)??new Set;r.has(e)||r.add(e),n.set(i,r)};var My=t=>{t.removeAttribute(xr.JSACTION),t.removeAttribute(Ko),t.__jsaction_fns=void 0},Ny=new g("",{factory:()=>({})}),Ju=new WeakMap;function hD(t,n){if(t==null||typeof t!="object")return;let e=Ju.get(t);e||(e=new WeakSet,Ju.set(t,e)),e.add(n)}function Wm(t,n){let e=n?.__jsaction_fns?.get(t.type);if(!(!e||!n?.isConnected)&&!(n&&Ju.get(t)?.has(n)))for(let i of e)i(t)}var em=new Map;function Ty(t,n){return em.set(t,n),()=>em.delete(t)}var cv=!1,Ay=(t,n,e,i)=>{};function gD(t,n,e,i){Ay(t,n,e,i)}function ky(){cv||(Ay=(t,n,e,i)=>{let r=t[gt].get(lt);em.get(r)?.(n,e,i)},cv=!0)}var Zo=new g("");function Xo(t){return(t.flags&32)===32}var vD="__nghData__",qm=vD,yD="__nghDeferData__",Ry=yD;var dc="ngh",Oy="nghm",Fy=()=>null;function bD(t,n,e=!1){let i=t.getAttribute(dc);if(i==null)return null;let[r,o]=i.split("|");if(i=e?o:r,!i)return null;let a=o?`|${o}`:"",s=e?r:a,c={};if(i!==""){let d=n.get(Xn,null,{optional:!0});d!==null&&(c=d.get(qm,[])[Number(i)])}let l={data:c,firstChild:Ic(t)};return e&&(l.firstChild=t,Nc(l,0,ji(t))),s?t.setAttribute(dc,s):t.removeAttribute(dc),l}function Py(){Fy=bD}function tm(t,n,e=!1){return Fy(t,n,e)}function Ly(t){let n=t._lView;return n[M].type===2?null:(Ni(n)&&(n=n[ue]),n)}function _D(t){return t.textContent?.replace(/\s/gm,"")}function wD(t){let n=jm(),e=n.createNodeIterator(t,NodeFilter.SHOW_COMMENT,{acceptNode(o){let a=_D(o);return a==="ngetn"||a==="ngtns"?NodeFilter.FILTER_ACCEPT:NodeFilter.FILTER_REJECT}}),i,r=[];for(;i=e.nextNode();)r.push(i);for(let o of r)o.textContent==="ngetn"?o.replaceWith(n.createTextNode("")):o.remove()}function Nc(t,n,e){t.segmentHeads??={},t.segmentHeads[n]=e}function nm(t,n){return t.segmentHeads?.[n]??null}function Vy(t){return t.get($m,!1,{optional:!0})}function CD(t,n){let e=t.data,i=e[gy]?.[n]??null;return i===null&&e[Mc]?.[n]&&(i=Ym(t,n)),i}function jy(t,n){return t.data[Mc]?.[n]??null}function Ym(t,n){let e=jy(t,n)??[],i=0;for(let r of e)i+=r[jo]*(r[Bm]??1);return i}function xD(t){if(typeof t.disconnectedNodes>"u"){let n=t.data[Hm];t.disconnectedNodes=n?new Set(n):null}return t.disconnectedNodes}function By(t,n){if(typeof t.disconnectedNodes>"u"){let e=t.data[Hm];t.disconnectedNodes=e?new Set(e):null}return!!xD(t)?.has(n)}function Tc(t,n){let e=t[ot];return e!==null&&!Ws()&&!Xo(n)&&!By(e,n.index-ue)}function ED(t,n){let e=n.get(Zo),r=n.get(Xn).get(Ry,{}),o=!1,a=t,s=null,c=[];for(;!o&&a;){o=e.has(a);let l=e.hydrating.get(a);if(s===null&&l!=null){s=l.promise;break}c.unshift(a),a=r[a][Cy]}return{parentBlockPromise:s,hydrationQueue:c}}function Pu(t){return!!t&&t.nodeType===Node.COMMENT_NODE&&t.textContent?.trim()===Oy}function lv(t){for(;t&&t.nodeType===Node.TEXT_NODE;)t=t.previousSibling;return t}function Hy(t){for(let i of t.body.childNodes)if(Pu(i))return;let n=lv(t.body.previousSibling);if(Pu(n))return;let e=lv(t.head.lastChild);if(!Pu(e))throw new _(-507,!1)}function zy(t,n){let e=t.contentQueries;if(e!==null){let i=I(null);try{for(let r=0;r<e.length;r+=2){let o=e[r],a=e[r+1];if(a!==-1){let s=t.data[a];Ro(o),s.contentQueries(2,n[a],a)}}}finally{I(i)}}}function im(t,n,e){Ro(0);let i=I(null);try{n(t,e)}finally{I(i)}}function Uy(t,n,e){if(mu(n)){let i=I(null);try{let r=n.directiveStart,o=n.directiveEnd;for(let a=r;a<o;a++){let s=t.data[a];if(s.contentQueries){let c=e[a];s.contentQueries(1,c,a)}}}finally{I(i)}}}var tn=(function(t){return t[t.Emulated=0]="Emulated",t[t.None=2]="None",t[t.ShadowDom=3]="ShadowDom",t[t.ExperimentalIsolatedShadowDom=4]="ExperimentalIsolatedShadowDom",t})(tn||{}),Tn=class{changingThisBreaksApplicationSecurity;constructor(n){this.changingThisBreaksApplicationSecurity=n}toString(){return`SafeValue must use [property]=binding: ${this.changingThisBreaksApplicationSecurity}`}},rm=class extends Tn{getTypeName(){return"HTML"}},om=class extends Tn{getTypeName(){return"Style"}},am=class extends Tn{getTypeName(){return"Script"}},sm=class extends Tn{getTypeName(){return"URL"}},cm=class extends Tn{getTypeName(){return"ResourceURL"}};function jt(t){return t instanceof Tn?t.changingThisBreaksApplicationSecurity:t}function ei(t,n){let e=$y(t);if(e!=null&&e!==n){if(e==="ResourceURL"&&n==="URL")return!0;throw new Error(`Required a safe ${n}, got a ${e} (see ${Xd})`)}return e===n}function $y(t){return t instanceof Tn&&t.getTypeName()||null}function Km(t){return new rm(t)}function Zm(t){return new om(t)}function Xm(t){return new am(t)}function Qm(t){return new sm(t)}function Jm(t){return new cm(t)}var rc;function SD(){if(rc===void 0&&(rc=null,mr.trustedTypes))try{rc=mr.trustedTypes.createPolicy("angular",{createHTML:t=>t,createScript:t=>t,createScriptURL:t=>t})}catch{}return rc}function Ac(t){return SD()?.createHTML(t)||t}function DD(t){let n=new dm(t);return ID()?new lm(n):n}var lm=class{inertDocumentHelper;constructor(n){this.inertDocumentHelper=n}getInertBodyElement(n){n="<body><remove></remove>"+n;try{let e=new window.DOMParser().parseFromString(Ac(n),"text/html").body;return e===null?this.inertDocumentHelper.getInertBodyElement(n):(e.firstChild?.remove(),e)}catch{return null}}},dm=class{inertDocument;constructor(n){this.inertDocument=n.implementation.createHTMLDocument("sanitization-inert")}getInertBodyElement(n){let e=this.inertDocument.createElement("template");return e.innerHTML=Ac(n),e}};function ID(){try{return!!new window.DOMParser().parseFromString(Ac(""),"text/html")}catch{return!1}}var MD=/^(?!javascript:)(?:[a-z0-9+.-]+:|[^&:\/?#]*(?:[\/?#]|$))/i;function Qo(t){return t=String(t),t.match(MD)?t:"unsafe:"+t}function An(t){let n=Object.create(null);for(let e of t.split(","))n[e]=!0;return n}function Jo(...t){let n=Object.create(null);for(let e of t)for(let i in e)Object.hasOwn(e,i)&&(n[i]=!0);return n}var Gy=An("area,br,col,hr,img,wbr"),Wy=An("colgroup,dd,dt,li,p,tbody,td,tfoot,th,thead,tr"),qy=An("rp,rt"),ND=Jo(qy,Wy),TD=Jo(Wy,An("address,article,aside,blockquote,caption,center,del,details,dialog,dir,div,dl,figure,figcaption,footer,h1,h2,h3,h4,h5,h6,header,hgroup,hr,ins,main,map,menu,nav,ol,pre,section,summary,table,ul")),AD=Jo(qy,An("a,abbr,acronym,audio,b,bdi,bdo,big,br,cite,code,del,dfn,em,font,i,img,ins,kbd,label,map,mark,picture,q,ruby,rp,rt,s,samp,small,source,span,strike,strong,sub,sup,time,track,tt,u,var,video")),dv=Jo(Gy,TD,AD,ND),Yy=An("background,cite,href,itemtype,longdesc,poster,src,xlink:href"),kD=An("abbr,accesskey,align,alt,autoplay,axis,bgcolor,border,cellpadding,cellspacing,class,clear,color,cols,colspan,compact,controls,coords,datetime,default,dir,download,face,headers,height,hidden,hreflang,hspace,ismap,itemscope,itemprop,kind,label,lang,language,loop,media,muted,nohref,nowrap,open,preload,rel,rev,role,rows,rowspan,rules,scope,scrolling,shape,size,sizes,span,srclang,srcset,start,summary,tabindex,target,title,translate,type,usemap,valign,value,vspace,width"),RD=An("aria-activedescendant,aria-atomic,aria-autocomplete,aria-busy,aria-checked,aria-colcount,aria-colindex,aria-colspan,aria-controls,aria-current,aria-describedby,aria-details,aria-disabled,aria-dropeffect,aria-errormessage,aria-expanded,aria-flowto,aria-grabbed,aria-haspopup,aria-hidden,aria-invalid,aria-keyshortcuts,aria-label,aria-labelledby,aria-level,aria-live,aria-modal,aria-multiline,aria-multiselectable,aria-orientation,aria-owns,aria-placeholder,aria-posinset,aria-pressed,aria-readonly,aria-relevant,aria-required,aria-roledescription,aria-rowcount,aria-rowindex,aria-rowspan,aria-selected,aria-setsize,aria-sort,aria-valuemax,aria-valuemin,aria-valuenow,aria-valuetext"),OD=Jo(Yy,kD,RD),FD=An("script,style,template"),PD=/^_(?:blank|self|parent|top)$/i,uv=/(?:^|[\t\n\f\r ])opener(?:$|[\t\n\f\r ])/i,LD=/(?:^|[\t\n\f\r ])no(?:opener|referrer)(?:$|[\t\n\f\r ])/i,VD=/[\t\n\f\r ]+/,um=class{sanitizedSomething=!1;buf=[];sanitizeChildren(n){let e=n.firstChild,i=!0,r=[];for(;e;){if(e.nodeType===Node.ELEMENT_NODE?i=this.startElement(e):e.nodeType===Node.TEXT_NODE?this.chars(e.nodeValue):this.sanitizedSomething=!0,i&&e.firstChild){r.push(e),e=Ic(e);continue}for(;e;){e.nodeType===Node.ELEMENT_NODE&&this.endElement(e);let o=ji(e);if(o){e=o;break}e=r.pop()}}return this.buf.join("")}startElement(n){let e=av(n).toLowerCase();if(!Object.hasOwn(dv,e))return this.sanitizedSomething=!0,!Object.hasOwn(FD,e);this.buf.push("<"),this.buf.push(e);let i=!1;if(e==="a"||e==="area"){let o=n.getAttribute("target");o&&!PD.test(o)&&(i=!0)}let r=n.attributes;for(let o=0;o<r.length;o++){let a=r.item(o),s=a.name,c=s.toLowerCase();if(!Object.hasOwn(OD,c)){this.sanitizedSomething=!0;continue}let l=a.value;if(Yy[c]&&(l=Qo(l)),c==="rel"){let d=this.sanitizeRel(l,i);if(i=!1,d===null)continue;l=d}this.buf.push(" ",s,'="',mv(l),'"')}return i&&this.buf.push(' rel="noopener"'),this.buf.push(">"),!0}sanitizeRel(n,e){let i=uv.test(n),r=e&&!LD.test(n);if(!i&&!r)return n;i&&(this.sanitizedSomething=!0);let o=n.split(VD).filter(a=>a&&!uv.test(a));return r&&o.push("noopener"),o.length===0?null:o.join(" ")}endElement(n){let e=av(n).toLowerCase();Object.hasOwn(dv,e)&&!Object.hasOwn(Gy,e)&&(this.buf.push("</"),this.buf.push(e),this.buf.push(">"))}chars(n){this.buf.push(mv(n))}},jD=/[\uD800-\uDBFF][\uDC00-\uDFFF]/g,BD=/([^\#-~ |!])/g;function mv(t){return t.replace(/&/g,"&amp;").replace(jD,function(n){let e=n.charCodeAt(0),i=n.charCodeAt(1);return"&#"+((e-55296)*1024+(i-56320)+65536)+";"}).replace(BD,function(n){return"&#"+n.charCodeAt(0)+";"}).replace(/</g,"&lt;").replace(/>/g,"&gt;")}var oc;function ep(t,n){let e=null;try{oc=oc||DD(t);let i=n?String(n):"";e=oc.getInertBodyElement(i);let r=5,o=i;do{if(r===0)throw new Error("Failed to sanitize html because the input is unstable");r--,i=o,o=e.innerHTML,pv(e),e=null,e=oc.getInertBodyElement(i)}while(i!==o);let s=new um().sanitizeChildren(Ky(e)||e);return Ac(s)}finally{e&&pv(e)}}function pv(t){let n=Ky(t)||t;for(;n.firstChild;)n.firstChild.remove()}function Ky(t){return"content"in t&&HD(t)?t.content:null}function HD(t){return t.nodeType===Node.ELEMENT_NODE&&t.nodeName==="TEMPLATE"}function Zy(t,n){return t.createText(n)}function zD(t,n,e){t.setValue(n,e)}function Xy(t,n){return t.createComment(cD(n))}function tp(t,n,e){return t.createElement(n,e)}function Oi(t,n,e,i,r){t.insertBefore(n,e,i,r)}function Qy(t,n,e){t.appendChild(n,e)}function fv(t,n,e,i,r){i!==null?Oi(t,n,e,i,r):Qy(t,n,e)}function np(t,n,e,i){t.removeChild(null,n,e,i)}function Jy(t){t.textContent=""}function UD(t,n,e,i,r,o,a){if(o==null)a?.(o,i||"",r),t.removeAttribute(n,r,e);else{let s=a==null?ur(o):a(o,i||"",r);t.setAttribute(n,r,s,e)}}function $D(t,n,e){t.setAttribute(n,"style",e)}function GD(t,n,e){e===""?t.removeAttribute(n,"class"):t.setAttribute(n,"class",e)}function eb(t,n,e){let{mergedAttrs:i,classes:r,styles:o}=e;i!==null&&WS(t,n,i),r!==null&&GD(t,n,r),o!==null&&$D(t,n,o)}function ip(t){let n=WD();return n?n.sanitize(He.URL,t)||"":ei(t,"URL")?jt(t):Qo(ur(t))}function WD(){let t=V();return t&&t[Xt].sanitizer}function tb(t){return t.ownerDocument.body}function qD(t,n,e){let i=t.length;for(;;){let r=t.indexOf(n,e);if(r===-1)return r;if(r===0||t.charCodeAt(r-1)<=32){let o=n.length;if(r+o===i||t.charCodeAt(r+o)<=32)return r}e=r+1}}var nb="ng-template";function YD(t,n,e,i){let r=0;if(i){for(;r<n.length&&typeof n[r]=="string";r+=2)if(n[r]==="class"&&qD(n[r+1].toLowerCase(),e,0)!==-1)return!0}else if(rp(t))return!1;if(r=n.indexOf(1,r),r>-1){let o;for(;++r<n.length&&typeof(o=n[r])=="string";)if(o.toLowerCase()===e)return!0}return!1}function rp(t){return t.type===4&&t.value!==nb}function KD(t,n,e){let i=t.type===4&&!e?nb:t.value;return n===i}function ZD(t,n,e){let i=4,r=t.attrs,o=r!==null?JD(r):0,a=!1;for(let s=0;s<n.length;s++){let c=n[s];if(typeof c=="number"){if(!a&&!Jt(i)&&!Jt(c))return!1;if(a&&Jt(c))continue;a=!1,i=c|i&1;continue}if(!a)if(i&4){if(i=2|i&1,c!==""&&!KD(t,c,e)||c===""&&n.length===1){if(Jt(i))return!1;a=!0}}else if(i&8){if(r===null||!YD(t,r,c,e)){if(Jt(i))return!1;a=!0}}else{let l=n[++s],d=XD(c,r,rp(t),e);if(d===-1){if(Jt(i))return!1;a=!0;continue}if(l!==""){let u;if(d>o?u="":u=r[d+1].toLowerCase(),i&2&&l!==u){if(Jt(i))return!1;a=!0}}}}return Jt(i)||a}function Jt(t){return(t&1)===0}function XD(t,n,e,i){if(n===null)return-1;let r=0;if(i||!e){let o=!1;for(;r<n.length;){let a=n[r];if(a===t)return r;if(a===3||a===6)o=!0;else if(a===1||a===2){let s=n[++r];for(;typeof s=="string";)s=n[++r];continue}else{if(a===4)break;if(a===0){r+=4;continue}}r+=o?1:2}return-1}else return e0(n,t)}function ib(t,n,e=!1){for(let i=0;i<n.length;i++)if(ZD(t,n[i],e))return!0;return!1}function QD(t){let n=t.attrs;if(n!=null){let e=n.indexOf(5);if((e&1)===0)return n[e+1]}return null}function JD(t){for(let n=0;n<t.length;n++){let e=t[n];if(Kv(e))return n}return t.length}function e0(t,n){let e=t.indexOf(4);if(e>-1)for(e++;e<t.length;){let i=t[e];if(typeof i=="number")return-1;if(i===n)return e;e++}return-1}function t0(t,n){e:for(let e=0;e<n.length;e++){let i=n[e];if(t.length===i.length){for(let r=0;r<t.length;r++)if(t[r]!==i[r])continue e;return!0}}return!1}function hv(t,n){return t?":not("+n.trim()+")":n}function n0(t){let n=t[0],e=1,i=2,r="",o=!1;for(;e<t.length;){let a=t[e];if(typeof a=="string")if(i&2){let s=t[++e];r+="["+a+(s.length>0?'="'+s+'"':"")+"]"}else i&8?r+="."+a:i&4&&(r+=" "+a);else r!==""&&!Jt(a)&&(n+=hv(o,r),r=""),i=a,o=o||!Jt(i);e++}return r!==""&&(n+=hv(o,r)),n}function i0(t){return t.map(n0).join(",")}function r0(t){let n=[],e=[],i=1,r=2;for(;i<t.length;){let o=t[i];if(typeof o=="string")r===2?o!==""&&n.push(o,t[++i]):r===8&&e.push(o);else{if(!Jt(r))break;r=o}i++}return e.length&&n.push(1,...e),n}var Nt={},mn=(function(t){return t[t.Important=1]="Important",t[t.DashCase=2]="DashCase",t})(mn||{}),o0;function op(t,n){return o0(t,n)}var ap=new Set;var PB=typeof document<"u"&&typeof document?.documentElement?.getAnimations=="function";var bc=new WeakMap;function rb(t){return t?t[Un]??t:null}var Er=new WeakSet;function a0(t,n,e){let i=bc.get(t);if(!i||i.length===0)return;let r=n.parentNode,o=n.previousSibling,a=rb(e);for(let s=i.length-1;s>=0;s--){let{el:c,declarationView:l}=i[s],d=c.parentNode;c===n?(i.splice(s,1),Er.add(c),c.dispatchEvent(new CustomEvent("animationend",{detail:{cancel:!0}}))):o&&c===o?(i.splice(s,1),c.dispatchEvent(new CustomEvent("animationend",{detail:{cancel:!0}})),c.parentNode?.removeChild(c)):d&&r&&d!==r&&(a===null||l===null||a===l)&&(i.splice(s,1),c.dispatchEvent(new CustomEvent("animationend",{detail:{cancel:!0}})),c.parentNode?.removeChild(c))}i.length===0&&bc.delete(t)}function s0(t,n,e){let i=rb(e),r=bc.get(t);r?r.some(o=>o.el===n)||r.push({el:n,declarationView:i}):bc.set(t,[{el:n,declarationView:i}])}var kc=(function(t){return t[t.CHANGE_DETECTION=0]="CHANGE_DETECTION",t[t.AFTER_NEXT_RENDER=1]="AFTER_NEXT_RENDER",t})(kc||{}),fn=new g(""),gv=new Set;function rn(t){gv.has(t)||(gv.add(t),performance?.mark?.("mark_feature_usage",{detail:{feature:t}}))}var Rc=(()=>{class t{impl=null;execute(){this.impl?.execute()}static \u0275prov=Z({token:t,providedIn:"root",factory:()=>new t})}return t})(),sp=[0,1,2,3],cp=(()=>{class t{ngZone=m(k);scheduler=m(Kt);errorHandler=m(rt,{optional:!0});sequences=new Set;deferredRegistrations=new Set;executing=!1;constructor(){m(fn,{optional:!0})}execute(){let e=this.sequences.size>0;e&&se(ne.AfterRenderHooksStart),this.executing=!0;for(let i of sp)for(let r of this.sequences)if(!(r.erroredOrDestroyed||!r.hooks[i]))try{r.pipelinedValue=this.ngZone.runOutsideAngular(()=>this.maybeTrace(()=>{let o=r.hooks[i];return o(r.pipelinedValue)},r.snapshot))}catch(o){r.erroredOrDestroyed=!0,this.errorHandler?.handleError(o)}this.executing=!1;for(let i of this.sequences)i.afterRun(),i.once&&(this.sequences.delete(i),i.destroy());for(let i of this.deferredRegistrations)this.sequences.add(i);this.deferredRegistrations.size>0&&this.scheduler.notify(7),this.deferredRegistrations.clear(),e&&se(ne.AfterRenderHooksEnd)}register(e){let{view:i}=e;i!==void 0?((i[Ii]??=[]).push(e),Ti(i),i[P]|=4096):this.addSequence(e)}addSequence(e){this.executing?this.deferredRegistrations.add(e):this.sequences.add(e),this.scheduler.notify(7)}unregister(e){this.executing&&this.sequences.has(e)?(e.erroredOrDestroyed=!0,e.pipelinedValue=void 0,e.once=!0):(this.sequences.delete(e),this.deferredRegistrations.delete(e))}maybeTrace(e,i){return i?i.run(kc.AFTER_NEXT_RENDER,e):e()}static \u0275prov=Z({token:t,providedIn:"root",factory:()=>new t})}return t})(),Bo=class{impl;hooks;view;once;snapshot;erroredOrDestroyed=!1;pipelinedValue=void 0;unregisterOnDestroy;constructor(n,e,i,r,o,a=null){this.impl=n,this.hooks=e,this.view=i,this.once=r,this.snapshot=a,this.unregisterOnDestroy=o?.onDestroy(()=>this.destroy())}afterRun(){this.erroredOrDestroyed=!1,this.pipelinedValue=void 0,this.snapshot?.dispose(),this.snapshot=null}destroy(){this.impl.unregister(this),this.unregisterOnDestroy?.();let n=this.view?.[Ii];n&&(this.view[Ii]=n.filter(e=>e!==this))}};function dt(t,n){let e=n?.injector??m(B);return rn("NgAfterNextRender"),l0(t,e,n,!0)}function c0(t){return t instanceof Function?[void 0,void 0,t,void 0]:[t.earlyRead,t.write,t.mixedReadWrite,t.read]}function l0(t,n,e,i){let r=n.get(Rc);r.impl??=n.get(cp);let o=n.get(fn,null,{optional:!0}),a=e?.manualCleanup!==!0?n.get(Ne):null,s=n.get(wr,null,{optional:!0}),c=new Bo(r.impl,c0(t),s?.view,i,a,o?.snapshot(null));return r.impl.register(c),c}var mm=null,ob=null;function vv(t,n,e,i){mm?.maybeQueueEnterAnimation(t,n,e,i)}function yv(t,n,e,i){mm===null?i(!1):mm.runLeaveAnimationsWithCallback(t,n,e,i)}function d0(t){ob?.initViewDetachAnimations(t)}function u0(t){ob?.clearViewDetachAnimations(t)}function Sr(t,n,e,i,r,o,a,s){if(r!=null){let c,l=!1;vt(r)?c=r:Ot(r)&&(l=!0,r=r[ct]);let d=$e(r);t===0&&i!==null?(vv(s,i,o,e),a==null?Qy(n,i,d):Oi(n,i,d,a||null,!0)):t===1&&i!==null?(Oi(n,i,d,a||null,!0),a0(o,d,s),Er.has(d)||vv(s,i,o,e)):t===2?(s?.[hg]?.leave?.has(o.index)&&s0(o,d,s),Er.delete(d),yv(s,o,e,u=>{if(Er.has(d)){Er.delete(d);return}np(n,d,l,u)})):t===3&&(Er.delete(d),yv(s,o,e,()=>{n.destroyNode(d)})),c!=null&&C0(n,t,e,c,o,i,a)}}function m0(t,n){ab(t,n),n[ct]=null,n[Ue]=null}function p0(t,n,e,i,r,o){i[ct]=r,i[Ue]=n,Fc(t,i,e,1,r,o)}function ab(t,n){n[Xt].changeDetectionScheduler?.notify(9),Fc(t,n,n[ce],2,null,null)}function f0(t){let n=t[vr];if(!n)return Lu(t[M],t);for(;n;){let e=null;if(Ot(n))e=n[vr];else{let i=n[Se];i&&(e=i)}if(!e){for(;n&&!n[Rt]&&n!==t;)Ot(n)&&Lu(n[M],n),n=n[Ee];n===null&&(n=t),Ot(n)&&Lu(n[M],n),e=n&&n[Rt]}n=e}}function lp(t,n){let e=t[Mi],i=e.indexOf(n);e.splice(i,1)}function Oc(t,n){if(Gn(n))return;let e=n[ce];e.destroyNode&&Fc(t,n,e,3,null,null),f0(n)}function Lu(t,n){if(Gn(n))return;let e=I(null);try{n[P]&=-129,n[P]|=256,n[St]&&Hn(n[St]),g0(t,n),h0(t,n),n[M].type===1&&n[ce].destroy();let i=n[$n];if(i!==null&&vt(n[Ee])){i!==n[Ee]&&lp(i,n);let r=n[cn];r!==null&&r.detachView(t)}Xu(n)}finally{I(e)}}function h0(t,n){let e=t.cleanup,i=n[gr];if(e!==null)for(let a=0;a<e.length-1;a+=2)if(typeof e[a]=="string"){let s=e[a+3];s>=0?i[s]():i[-s].unsubscribe(),a+=2}else{let s=i[e[a+1]];e[a].call(s)}i!==null&&(n[gr]=null);let r=n[bn];if(r!==null){n[bn]=null;for(let a=0;a<r.length;a++){let s=r[a];s()}}let o=n[_n];if(o!==null){n[_n]=null;for(let a of o)a.destroy()}}function g0(t,n){let e;if(t!=null&&(e=t.destroyHooks)!=null)for(let i=0;i<e.length;i+=2){let r=n[e[i]];if(!(r instanceof Pi)){let o=e[i+1];if(Array.isArray(o))for(let a=0;a<o.length;a+=2){let s=r[o[a]],c=o[a+1];se(ne.LifecycleHookStart,s,c);try{c.call(s)}finally{se(ne.LifecycleHookEnd,s,c)}}else{se(ne.LifecycleHookStart,r,o);try{o.call(r)}finally{se(ne.LifecycleHookEnd,r,o)}}}}}function sb(t,n,e){if(n===null)throw new _(510,!1);return v0(t,n.parent,e)}function v0(t,n,e){let i=n;for(;i!==null&&i.type&168;)n=i,i=n.parent;if(i===null)return e[ct];if(ln(i)){let{encapsulation:r}=t.data[i.directiveStart+i.componentOffset];if(r===tn.None||r===tn.Emulated)return null}return Ft(i,e)}function cb(t,n,e){return b0(t,n,e)}function y0(t,n,e){return t.type&40?Ft(t,e):null}var b0=y0,bv;function dp(t,n,e,i){let r=sb(t,i,n),o=n[ce],a=i.parent||n[Ue],s=cb(a,i,n);if(r!=null)if(Array.isArray(e))for(let c=0;c<e.length;c++)fv(o,r,e[c],s,!1);else fv(o,r,e,s,!1);bv!==void 0&&bv(o,i,n,e,r)}function Po(t,n){if(n!==null){let e=n.type;if(e&3)return Ft(n,t);if(e&4)return pm(-1,t[n.index]);if(e&8){let i=n.child;if(i!==null)return Po(t,i);{let r=t[n.index];return vt(r)?pm(-1,r):$e(r)}}else{if(e&128)return Po(t,n.next);if(e&32)return op(n,t)()||$e(t[n.index]);{let i=lb(t,n);if(i!==null){if(Array.isArray(i))return i[0];let r=wn(t[Be]);return Po(r,i)}else return Po(t,n.next)}}}return null}function lb(t,n){if(n!==null){let i=t[Be][Ue],r=n.projection;return i.projection[r]}return null}function pm(t,n){let e=Se+t+1;if(e<n.length){let i=n[e],r=i[M].firstChild;if(r!==null)return Po(i,r)}return n[En]}function up(t,n,e,i,r,o,a){for(;e!=null;){let s=i[gt];if(e.type===128){e=e.next;continue}let c=i[e.index],l=e.type;if(a&&n===0&&(c&&Nr($e(c),i),e.flags|=2),!Xo(e))if(l&8)up(t,n,e.child,i,r,o,!1),Sr(n,t,s,r,c,e,o,i);else if(l&32){let d=op(e,i),u;for(;u=d();)Sr(n,t,s,r,u,e,o,i);Sr(n,t,s,r,c,e,o,i)}else l&16?db(t,n,i,e,r,o):Sr(n,t,s,r,c,e,o,i);e=a?e.projectionNext:e.next}}function Fc(t,n,e,i,r,o){t.type===3?_0(e,i,n,r,o):up(e,i,t.firstChild,n,r,o,!1)}function _0(t,n,e,i,r){let a=e[M].firstChild,s=a.next,c=$e(e[a.index]),l=$e(e[s.index]),d=s.index+1,u=e[d];if(n===1||n===0)i!==null&&(u&&u.hasChildNodes()?Oi(t,i,u,r,!0):(Oi(t,i,c,r,!0),Oi(t,i,l,r,!0)));else if(n===2){if(u||(u=document.createDocumentFragment(),e[d]=u),c&&c.parentNode===u)return;let f=c;for(;f!==null;){let p=f.nextSibling;if(u.appendChild(f),f===l)break;f=p}}}function w0(t,n,e){let i=n[ce],r=sb(t,e,n),o=e.parent||n[Ue],a=cb(o,e,n);db(i,0,n,e,r,a)}function db(t,n,e,i,r,o){let a=e[Be],c=a[Ue].projection[i.projection];if(Array.isArray(c))for(let l=0;l<c.length;l++){let d=c[l];Sr(n,t,e[gt],r,d,i,o,e)}else{let l=c,d=a[Ee];yc(i)&&(l.flags|=128),up(t,n,l,d,r,o,!0)}}function C0(t,n,e,i,r,o,a){let s=i[En],c=$e(i);if(s!==c&&Sr(n,t,e,o,s,r,a),(i[P]&4)===0)for(let l=Se;l<i.length;l++){let d=i[l];Fc(d[M],d,t,n,o,s)}}function x0(t,n,e,i,r){if(n)r?t.addClass(e,i):t.removeClass(e,i);else{let o=i.indexOf("-")===-1?void 0:mn.DashCase;r==null?t.removeStyle(e,i,o):(typeof r=="string"&&r.endsWith("!important")&&(r=r.slice(0,-10),o|=mn.Important),t.setStyle(e,i,r,o))}}function mp(t,n,e,i,r,o,a,s,c,l,d){let u=ue+i,f=u+r,p=E0(u,f),h=typeof l=="function"?l():l;return p[M]={type:t,blueprint:p,template:e,queries:null,viewQuery:s,declTNode:n,data:p.slice().fill(null,u),bindingStartIndex:u,expandoStartIndex:f,hostBindingOpCodes:null,firstCreatePass:!0,firstUpdatePass:!0,staticViewQueries:!1,staticContentQueries:!1,preOrderHooks:null,preOrderCheckHooks:null,contentHooks:null,contentCheckHooks:null,viewHooks:null,viewCheckHooks:null,destroyHooks:null,cleanup:null,contentQueries:null,components:null,directiveRegistry:typeof o=="function"?o():o,pipeRegistry:typeof a=="function"?a():a,firstChild:null,schemas:c,consts:h,incompleteFirstPass:!1,ssrId:d}}function E0(t,n){let e=[];for(let i=0;i<n;i++)e.push(i<t?null:Nt);return e}function S0(t){let n=t.tView;return n===null||n.incompleteFirstPass?t.tView=mp(1,null,t.template,t.decls,t.vars,t.directiveDefs,t.pipeDefs,t.viewQuery,t.schemas,t.consts,t.id):n}function pp(t,n,e,i,r,o,a,s,c,l,d){let u=n.blueprint.slice();return u[ct]=r,u[P]=i|4|128|8|64|1024,(l!==null||t&&t[P]&2048)&&(u[P]|=2048),hu(u),u[Ee]=u[Un]=t,u[De]=e,u[Xt]=a||t&&t[Xt],u[ce]=s||t&&t[ce],u[gt]=c||t&&t[gt]||null,u[Ue]=o,u[No]=uD(),u[ot]=d,u[uu]=l,u[Be]=n.type==2?t[Be]:u,u}function D0(t,n,e){let i=Ft(n,t),r=S0(e),o=t[Xt].rendererFactory,a=fp(t,pp(t,r,null,ub(e),i,n,null,o.createRenderer(i,e),null,null,null));return t[n.index]=a}function ub(t){let n=16;return t.onPush&&(n=64),n}function mb(t,n,e,i){if(e===0)return-1;let r=n.length;for(let o=0;o<e;o++)n.push(i),t.blueprint.push(i),t.data.push(null);return r}function fp(t,n){return t[vr]?t[du][Rt]=n:t[vr]=n,t[du]=n,n}function A(t=1){pb(Te(),V(),dn()+t,!1)}function pb(t,n,e,i){if(!i)if((n[P]&3)===3){let o=t.preOrderCheckHooks;o!==null&&sc(n,o,e)}else{let o=t.preOrderHooks;o!==null&&cc(n,o,0,e)}Yn(e)}var Pc=(function(t){return t[t.None=0]="None",t[t.SignalBased=1]="SignalBased",t[t.HasDecoratorInputTransform=2]="HasDecoratorInputTransform",t})(Pc||{});function fm(t,n,e,i){let r=I(null);try{let[o,a,s]=t.inputs[e],c=null;(a&Pc.SignalBased)!==0&&(c=n[o][ze]),c!==null&&c.transformFn!==void 0?i=c.transformFn(i):s!==null&&(i=s.call(n,i)),t.setInput!==null?t.setInput(n,c,i,e,o):$v(n,c,o,i)}finally{I(r)}}function fb(t,n,e,i,r){let o=dn(),a=i&2;try{Yn(-1),a&&n.length>ue&&pb(t,n,ue,!1);let s=a?ne.TemplateUpdateStart:ne.TemplateCreateStart;se(s,r,e),e(i,r)}finally{Yn(o);let s=a?ne.TemplateUpdateEnd:ne.TemplateCreateEnd;se(s,r,e)}}function hb(t,n,e){_b(t,n,e),(e.flags&64)===64&&wb(t,n,e)}function Lc(t,n,e=Ft){let i=n.localNames;if(i!==null){let r=n.index+1;for(let o=0;o<i.length;o+=2){let a=i[o+1],s=a===-1?e(n,t):t[a];t[r++]=s}}}function I0(t,n,e,i){let o=i.get(zm,xy)||e===tn.ShadowDom||e===tn.ExperimentalIsolatedShadowDom,a=t.selectRootElement(n,o);return M0(a),a}function M0(t){gb(t)}var gb=()=>null;function N0(t){cy(t)?Jy(t):wD(t)}function vb(){gb=N0}function T0(t){return t==="class"?"className":t==="for"?"htmlFor":t==="formaction"?"formAction":t==="innerHtml"?"innerHTML":t==="readonly"?"readOnly":t==="tabindex"?"tabIndex":t}function A0(t,n,e,i,r,o){let a=n[M];if(gp(t,a,n,e,i)){ln(t)&&k0(n,t.index);return}t.type&3&&(e=T0(e)),yb(t,n,e,i,r,o)}function yb(t,n,e,i,r,o){if(t.type&3){let a=Ft(t,n);i=o!=null?o(i,t.value||"",e):i,i=bb(e,a,i),r.setProperty(a,e,i)}else t.type&12}function bb(t,n,e,i=!1){return t==="src"&&(n.tagName==="IMG"||n.tagName==="VIDEO")?e==null?i?e:"":jt(e):e}function k0(t,n){let e=Pt(n,t);e[P]&16||(e[P]|=64)}function _b(t,n,e){let i=e.directiveStart,r=e.directiveEnd;ln(e)&&D0(n,e,t.data[i+e.componentOffset]),t.firstCreatePass||vc(e,n);let o=e.initialInputs;for(let a=i;a<r;a++){let s=t.data[a],c=Vo(n,t,a,e);if(Nr(c,n),o!==null&&F0(n,a-i,c,s,e,o),Sn(s)){let l=Pt(e.index,n);l[De]=Vo(n,t,a,e)}}}function wb(t,n,e){let i=e.directiveStart,r=e.directiveEnd,o=e.index,a=Rg();try{Yn(o);for(let s=i;s<r;s++){let c=t.data[s],l=n[s];Ys(s),(c.hostBindings!==null||c.hostVars!==0||c.hostAttrs!==null)&&R0(c,l)}}finally{Yn(-1),Ys(a)}}function R0(t,n){t.hostBindings!==null&&t.hostBindings(1,n)}function Cb(t,n){let e=t.directiveRegistry,i=null;if(e)for(let r=0;r<e.length;r++){let o=e[r];ib(n,o.selectors,!1)&&(i??=[],Sn(o)?i.unshift(o):i.push(o))}return i}function O0(t,n,e,i,r,o){let a=Ft(t,n);i=bb(e,a,i,!0),UD(n[ce],a,o,t.value,e,i,r)}function F0(t,n,e,i,r,o){let a=o[n];if(a!==null)for(let s=0;s<a.length;s+=2){let c=a[s],l=a[s+1];fm(i,e,c,l)}}function xb(t,n,e,i,r){let o=ue+e,a=n[M],s=r(a,n,t,i,e);n[o]=s,_r(t,!0);let c=t.type===2;return c?(eb(n[ce],s,t),(Eg()===0||Ao(t))&&Nr(s,n),Sg()):Nr(s,n),tc()&&(!c||!Xo(t))&&dp(a,n,s,t),t}function Eb(t){let n=t;return xu()?Eu():(n=n.parent,_r(n,!1)),n}function hp(t,n){let e=t[gt];if(!e)return;let i;try{i=e.get(In,null)}catch{i=null}i?.(n)}function gp(t,n,e,i,r){let o=t.inputs?.[i],a=t.hostDirectiveInputs?.[i],s=!1;if(a)for(let c=0;c<a.length;c+=2){let l=a[c],d=a[c+1],u=n.data[l];fm(u,e[l],d,r),s=!0}if(o)for(let c of o){let l=e[c],d=n.data[c];fm(d,l,i,r),s=!0}return s}function P0(t,n){let e=Pt(n,t),i=e[M];L0(i,e);let r=e[ct];r!==null&&e[ot]===null&&(e[ot]=tm(r,e[gt])),se(ne.ComponentStart);try{vp(i,e,e[De])}finally{se(ne.ComponentEnd,e[De])}}function L0(t,n){for(let e=n.length;e<t.blueprint.length;e++)n.push(t.blueprint[e])}function vp(t,n,e){Zs(n);try{let i=t.viewQuery;i!==null&&im(1,i,e);let r=t.template;r!==null&&fb(t,n,r,1,e),t.firstCreatePass&&(t.firstCreatePass=!1),n[cn]?.finishViewCreation(t),t.staticContentQueries&&zy(t,n),t.staticViewQueries&&im(2,t.viewQuery,e);let o=t.components;o!==null&&V0(n,o)}catch(i){throw t.firstCreatePass&&(t.incompleteFirstPass=!0,t.firstCreatePass=!1),i}finally{n[P]&=-5,Xs()}}function V0(t,n){for(let e=0;e<n.length;e++)P0(t,n[e])}function Rr(t,n,e,i){let r=I(null);try{let o=n.tView,a=pp(t,o,e,16,null,n,null,null,i?.injector??null,i?.embeddedViewInjector??null,i?.dehydratedView??null),s=t[n.index];a[$n]=s;let c=t[cn];return c!==null&&(a[cn]=c.createEmbeddedView(o)),vp(o,a,e),a}finally{I(r)}}function Li(t,n){return!n||n.firstChild===null||yc(t)}function Ho(t,n,e,i,r=!1){if(t.type===3){let o=t.firstChild,a=o.next,s=$e(n[o.index]),c=$e(n[a.index]),l=s;for(;l!==null&&(i.push(l),l!==c);)l=l.nextSibling;return i}for(;e!==null;){if(e.type===128){e=r?e.projectionNext:e.next;continue}let o=n[e.index];if(o!==null)if(vt(o)){let s=o[En];s!==o[ct]&&i.push($e(o)),o[P]&4||Sb(o,i),i.push(s)}else i.push($e(o));let a=e.type;if(a&8)Ho(t,n,e.child,i);else if(a&32){let s=op(e,n),c;for(;c=s();)i.push(c)}else if(a&16){let s=lb(n,e);if(Array.isArray(s))i.push(...s);else{let c=wn(n[Be]);Ho(c[M],c,s,i,!0)}}e=r?e.projectionNext:e.next}return i}function Sb(t,n){for(let e=Se;e<t.length;e++){let i=t[e],r=i[M].firstChild;r!==null&&Ho(i[M],i,r,n)}}function Db(t){if(t[Ii]!==null){for(let n of t[Ii])n.impl.addSequence(n);t[Ii].length=0}}var Ib=[];function j0(t){return t[St]??B0(t)}function B0(t){let n=Ib.pop()??Object.create(z0);return n.lView=t,n}function H0(t){t.lView[St]!==t&&(t.lView=null,Ib.push(t))}var z0=te(E({},di),{consumerIsAlwaysLive:!0,kind:"template",consumerMarkedDirty:t=>{Ti(t.lView)},consumerOnSignalRead(){this.lView[St]=this}});function U0(t){let n=t[St]??Object.create($0);return n.lView=t,n}var $0=te(E({},di),{consumerIsAlwaysLive:!0,kind:"template",consumerMarkedDirty:t=>{let n=wn(t.lView);for(;n&&!Mb(n[M]);)n=wn(n);n&&Us(n)},consumerOnSignalRead(){this.lView[St]=this}});function Mb(t){return t.type!==2}function Nb(t){if(t[_n]===null)return;let n=!0;for(;n;){let e=!1;for(let i of t[_n])if(i.dirty&&(e=!0,i.zone===null||Zone.current===i.zone?i.run():i.zone.run(()=>i.run()),t[_n]===null))return;n=e&&!!(t[P]&4096)}}var G0=100;function Tb(t,n=0){let i=t[Xt].rendererFactory,r=!1;r||i.begin?.();try{W0(t,n)}finally{r||i.end?.()}}function W0(t,n){let e=Su();try{wo(!0),hm(t,n);let i=0;for(;ko(t);){if(i===G0)throw new _(103,!1);i++,hm(t,1)}}finally{wo(e)}}function q0(t,n,e,i){if(Gn(n))return;let r=n[P],o=!1,a=!1;Zs(n);let s=!0,c=null,l=null;o||(Mb(t)?(l=j0(n),c=Bn(l)):za()===null?(s=!1,l=U0(n),c=Bn(l)):n[St]&&(Hn(n[St]),n[St]=null));try{hu(n),Tg(t.bindingStartIndex),e!==null&&fb(t,n,e,2,i);let d=(r&3)===3;if(!o)if(d){let p=t.preOrderCheckHooks;p!==null&&sc(n,p,null)}else{let p=t.preOrderHooks;p!==null&&cc(n,p,0,null),Ou(n,0)}if(a||Y0(n),Nb(n),Ab(n,0),t.contentQueries!==null&&zy(t,n),!o)if(d){let p=t.contentCheckHooks;p!==null&&sc(n,p)}else{let p=t.contentHooks;p!==null&&cc(n,p,1),Ou(n,1)}Z0(t,n);let u=t.components;u!==null&&Rb(n,u,0);let f=t.viewQuery;if(f!==null&&im(2,f,i),!o)if(d){let p=t.viewCheckHooks;p!==null&&sc(n,p)}else{let p=t.viewHooks;p!==null&&cc(n,p,2),Ou(n,2)}if(t.firstUpdatePass===!0&&(t.firstUpdatePass=!1),n[Hs]){for(let p of n[Hs])p();n[Hs]=null}o||(Db(n),n[P]&=-73)}catch(d){yp(n,d,!o)}finally{l!==null&&(ui(l,c),s&&H0(l)),Xs()}}function yp(t,n,e=!1){let i=!1,r=n,o=t,a=I(null);try{for(;o!==null;){if(vt(o)){o=o[Ee];continue}let s=o[yr];if(s)try{let c=t[Be][De],l=c?.constructor,d={declarationInstance:c,declarationType:l,caughtBy:s},u=I(null);try{s(Wg(r),d)}finally{I(u)}i=!0;break}catch(c){r=c}o=o[Ee]}}finally{I(a)}if(!i)throw e&&Ti(t),r}function Ab(t,n){for(let e=uy(t);e!==null;e=my(e))for(let i=Se;i<e.length;i++){let r=e[i];kb(r,n)}}function Y0(t){for(let n=uy(t);n!==null;n=my(n)){if(!(n[P]&2))continue;let e=n[Mi];for(let i=0;i<e.length;i++){let r=e[i];Us(r)}}}function K0(t,n,e){se(ne.ComponentStart);let i=Pt(n,t);try{kb(i,e)}finally{se(ne.ComponentEnd,i[De])}}function kb(t,n){zs(t)&&hm(t,n)}function hm(t,n){let i=t[M],r=t[P],o=t[St],a=!!(n===0&&r&16);if(a||=!!(r&64&&n===0),a||=!!(r&1024),a||=!!(o?.dirty&&Xi(o)),a||=!1,o&&(o.dirty=!1),t[P]&=-5121,a)q0(i,t,i.template,t[De]);else if(r&4096){let s=I(null);try{try{Nb(t)}catch(l){yp(t,l,!0)}Ab(t,1);let c=i.components;c!==null&&Rb(t,c,1),Db(t)}finally{I(s)}}}function Rb(t,n,e){for(let i=0;i<n.length;i++)K0(t,n[i],e)}function Z0(t,n){let e=t.hostBindingOpCodes;if(e!==null)try{for(let i=0;i<e.length;i++){let r=e[i];if(r<0)Yn(~r);else{let o=r,a=e[++i],s=e[++i];kg(a,o);let c=n[o];se(ne.HostBindingsUpdateStart,c);try{s(2,c)}finally{se(ne.HostBindingsUpdateEnd,c)}}}}finally{Yn(-1)}}function bp(t,n){let e=Su()?64:1088;for(t[Xt].changeDetectionScheduler?.notify(n);t;){t[P]|=e;let i=wn(t);if(Ni(t)&&!i)return t;t=i}return null}function Ob(t,n,e,i){return[t,!0,0,n,null,i,null,e,null,null]}function Fb(t,n){let e=Se+n;if(e<t.length)return t[e]}function Or(t,n,e,i=!0){let r=n[M];if(X0(r,n,t,e),i){let a=pm(e,t),s=n[ce],c=s.parentNode(t[En]);c!==null&&p0(r,t[Ue],s,n,c,a)}let o=n[ot];o!==null&&o.firstChild!==null&&(o.firstChild=null)}function _p(t,n){let e=zo(t,n);return e!==void 0&&Oc(e[M],e),e}function zo(t,n){if(t.length<=Se)return;let e=Se+n,i=t[e];if(i){let r=i[$n];r!==null&&r!==t&&lp(r,i),n>0&&(t[e-1][Rt]=i[Rt]);let o=Io(t,Se+n);m0(i[M],i);let a=o[cn];a!==null&&a.detachView(o[M]),i[Ee]=null,i[Rt]=null,i[P]&=-129}return i}function X0(t,n,e,i){let r=Se+i,o=e.length;i>0&&(e[r-1][Rt]=n),i<o-Se?(n[Rt]=e[r],ou(e,Se+i,n)):(e.push(n),n[Rt]=null),n[Ee]=e;let a=n[$n];a!==null&&e!==a&&Pb(a,n);let s=n[cn];s!==null&&s.insertView(t),$s(n),n[P]|=128}function Pb(t,n){let e=t[Mi],i=n[Ee];if(Ot(i))t[P]|=2;else{let r=i[Ee][Be];n[Be]!==r&&(t[P]|=2)}e===null?t[Mi]=[n]:e.push(n)}var Qn=class{_lView;_cdRefInjectingView;_appRef=null;_attachedToViewContainer=!1;exhaustive;get rootNodes(){let n=this._lView,e=n[M];return Ho(e,n,e.firstChild,[])}constructor(n,e){this._lView=n,this._cdRefInjectingView=e}get context(){return this._lView[De]}set context(n){this._lView[De]=n}get destroyed(){return Gn(this._lView)}destroy(){if(this._appRef)this._appRef.detachView(this);else if(this._attachedToViewContainer){let n=this._lView[Ee];if(vt(n)){let e=n[To],i=e?e.indexOf(this):-1;i>-1&&(zo(n,i),Io(e,i))}this._attachedToViewContainer=!1}Oc(this._lView[M],this._lView)}onDestroy(n){Gs(this._lView,n)}markForCheck(){bp(this._cdRefInjectingView||this._lView,4)}detach(){this._lView[P]&=-129}reattach(){$s(this._lView),this._lView[P]|=128}detectChanges(){this._lView[P]|=1024,Tb(this._lView)}checkNoChanges(){}attachToViewContainerRef(){if(this._appRef)throw new _(902,!1);this._attachedToViewContainer=!0}detachFromAppRef(){this._appRef=null;let n=Ni(this._lView),e=this._lView[$n];e!==null&&!n&&lp(e,this._lView),ab(this._lView[M],this._lView)}attachToAppRef(n){if(this._attachedToViewContainer)throw new _(902,!1);this._appRef=n;let e=Ni(this._lView),i=this._lView[$n];i!==null&&!e&&Pb(i,this._lView),$s(this._lView)}};var nn=(()=>{class t{_declarationLView;_declarationTContainer;elementRef;static __NG_ELEMENT_ID__=Q0;constructor(e,i,r){this._declarationLView=e,this._declarationTContainer=i,this.elementRef=r}get ssrId(){return this._declarationTContainer.tView?.ssrId||null}createEmbeddedView(e,i){return this.createEmbeddedViewImpl(e,i)}createEmbeddedViewImpl(e,i,r){let o=Rr(this._declarationLView,this._declarationTContainer,e,{embeddedViewInjector:i,dehydratedView:r});return new Qn(o)}}return t})();function Q0(){return Vc(Ge(),V())}function Vc(t,n){return t.type&4?new nn(n,t,kr(t,n)):null}function Fr(t,n,e,i,r){let o=t.data[n];if(o===null)o=J0(t,n,e,i,r),Ag()&&(o.flags|=32);else if(o.type&64){o.type=e,o.value=i,o.attrs=r;let a=Ig();o.injectorIndex=a===null?-1:a.injectorIndex}return _r(o,!0),o}function J0(t,n,e,i,r){let o=Cu(),a=xu(),s=a?o:o&&o.parent,c=t.data[n]=tI(t,s,e,n,i,r);return eI(t,c,o,a),c}function eI(t,n,e,i){t.firstChild===null&&(t.firstChild=n),e!==null&&(i?e.child==null&&n.parent!==null&&(e.child=n):e.next===null&&(e.next=n,n.prev=e))}function tI(t,n,e,i,r,o){let a=n?n.injectorIndex:-1,s=0;return Ws()&&(s|=128),{type:e,index:i,insertBeforeIndex:null,injectorIndex:a,directiveStart:-1,directiveEnd:-1,directiveStylingLast:-1,componentOffset:-1,controlDirectiveIndex:-1,customControlIndex:-1,propertyBindings:null,flags:s,providerIndexes:0,value:r,namespace:ec(),attrs:o,mergedAttrs:null,localNames:null,initialInputs:null,inputs:null,hostDirectiveInputs:null,outputs:null,hostDirectiveOutputs:null,directiveToIndex:null,tView:null,next:null,prev:null,projectionNext:null,child:null,parent:n,projection:null,styles:null,stylesWithoutHost:null,residualStyles:void 0,classes:null,classesWithoutHost:null,residualClasses:void 0,classBindings:0,styleBindings:0}}var nI=new RegExp(`^(\\d+)*(${hy}|${fy})*(.*)`);function iI(t){let n=t.match(nI),[e,i,r,o]=n,a=i?parseInt(i,10):r,s=[];for(let[c,l,d]of o.matchAll(/(f|n)(\d*)/g)){let u=parseInt(d,10)||1;s.push(l,u)}return[a,...s]}function rI(t){return!t.prev&&t.parent?.type===8}function Vu(t){return t.index-ue}function oI(t,n){let e=t.i18nNodes;if(e)return e.get(n)}function jc(t,n,e,i){let r=Vu(i),o=oI(t,r);if(o===void 0){let a=t.data[by];if(a?.[r])o=sI(a[r],e);else if(n.firstChild===i)o=t.firstChild;else{let s=i.prev===null,c=i.prev??i.parent;if(rI(i)){let l=Vu(i.parent);o=nm(t,l)}else{let l=Ft(c,e);if(s)o=Ic(l);else{let d=Vu(c),u=nm(t,d);if(c.type===2&&u){let p=Ym(t,d)+1;o=Bc(p,u)}else o=ji(l)}}}}return o}function Bc(t,n){let e=n;for(let i=0;i<t;i++){if(e==null)throw new _(-501,!1);e=ji(e)}return e}function aI(t,n){let e=t;for(let i=0;i<n.length;i+=2){let r=n[i],o=n[i+1];for(let a=0;a<o;a++){if(!e)throw new _(-509,!1);switch(r){case pD:e=Ic(e);break;case fD:e=ji(e);break}}}if(!e)throw new _(-509,!1);return e}function sI(t,n){let[e,...i]=iI(t),r;if(e===fy)r=n[Be][ct];else if(e===hy)r=tb(n[Be][ct]);else{let o=Number(e);r=$e(n[o+ue])}return aI(r,i)}var cI=!1;function Lb(t){cI=t}function lI(t){let n=t[ot];if(n){let{i18nNodes:e,dehydratedIcuData:i}=n;if(e&&i){let r=t[ce];for(let o of i.values())dI(r,e,o)}n.i18nNodes=void 0,n.dehydratedIcuData=void 0}}function dI(t,n,e){for(let i of e.node.cases[e.case]){let r=n.get(i.index-ue);r&&np(t,r,!1)}}function Hc(t){let n=t[Qt]??[],i=t[Ee][ce],r=[];for(let o of n)o.data[_y]!==void 0?r.push(o):Vb(o,i);t[Qt]=r}function uI(t){let{lContainer:n}=t,e=n[Qt];if(e===null)return;let r=n[Ee][ce];for(let o of e)Vb(o,r)}function Vb(t,n){let e=0,i=t.firstChild;if(i){let r=t.data[jo];for(;e<r;){let o=ji(i);np(n,i,!1),i=o,e++}}}function zc(t){Hc(t);let n=t[ct];Ot(n)&&_c(n);for(let e=Se;e<t.length;e++)_c(t[e])}function _c(t){lI(t);let n=t[M];for(let e=ue;e<n.bindingStartIndex;e++)if(vt(t[e])){let i=t[e];zc(i)}else Ot(t[e])&&_c(t[e])}function wp(t){let n=t._views;for(let e of n){let i=Ly(e);i!==null&&i[ct]!==null&&(Ot(i)?_c(i):zc(i))}}function mI(t,n,e,i){t!==null&&(e.cleanup(n),zc(t.lContainer),wp(i))}function pI(t,n){let e=[];for(let i of n)for(let r=0;r<(i[Bm]??1);r++){let o={data:i,firstChild:null};i[jo]>0&&(o.firstChild=t,t=Bc(i[jo],t)),e.push(o)}return[t,e]}var jb=()=>null,Bb=()=>null;function Hb(){jb=fI,Bb=hI}function fI(t,n){return Ub(t,n)?t[Qt].shift():(Hc(t),null)}function Uo(t,n){return jb(t,n)}function hI(t,n,e){if(n.tView.ssrId===null)return null;let i=Uo(t,n.tView.ssrId);return e[M].firstUpdatePass&&i===null&&gI(e,n),i}function zb(t,n,e){return Bb(t,n,e)}function gI(t,n){let e=n;for(;e;){if(_v(t,e))return;if((e.flags&256)===256)break;e=e.prev}for(e=n.next;e&&(e.flags&512)===512;){if(_v(t,e))return;e=e.next}}function Ub(t,n){let e=t[Qt];return!n||e===null||e.length===0?!1:e[0].data[yy]===n}function _v(t,n){let e=n.tView?.ssrId;if(e==null)return!1;let i=t[n.index];return vt(i)&&Ub(i,e)?(Hc(i),!0):!1}var $b=class{},Pe=class{},Ae=class{destroyNode=null;static __NG_ELEMENT_ID__=()=>vI()};function vI(){let t=V(),n=Ge(),e=Pt(n.index,t);return(Ot(e)?e:t)[ce]}var Gb=(()=>{class t{static \u0275prov=Z({token:t,providedIn:"root",factory:()=>null})}return t})();function Wb(t){return t.debugInfo?.className||t.type.name||null}var uc={},Fi=class{injector;parentInjector;constructor(n,e){this.injector=n,this.parentInjector=e}get(n,e,i){let r=this.injector.get(n,uc,i);return r!==uc||e===uc?r:this.parentInjector.get(n,e,i)}};function pn(t,n,e){if(e===Nt)return!1;let i=t[n];return Object.is(i,e)?!1:(t[n]=e,!0)}function yI(t,n,e,i){let r=pn(t,n,e);return pn(t,n+1,i)||r}function mc(t,n,e){return function i(r){let o=i.__ngNativeEl__;o!==void 0&&hD(r,o);let a=ln(t)?Pt(t.index,n):n;bp(a,5);let s=n[De],c=wv(n,s,e,r),l=i.__ngNextListenerFn__;for(;l;)c=wv(n,s,l,r)&&c,l=l.__ngNextListenerFn__;return c}}function wv(t,n,e,i){let r=I(null);try{return se(ne.OutputStart,n,e),e(i)!==!1}catch(o){return hp(t,o),!1}finally{se(ne.OutputEnd,n,e),I(r)}}function qb(t,n,e,i,r,o,a,s){let c=Ao(t),l=!1,d=null;if(!i&&c&&(d=_I(n,e,o,t.index)),d!==null){let u=d.__ngLastListenerFn__||d;u.__ngNextListenerFn__=a,d.__ngLastListenerFn__=a,l=!0}else{let u=Ft(t,e),f=i?i(u):u;gD(e,f,o,s),i||(s.__ngNativeEl__=u);let p=r.listen(f,o,s);if(!bI(o)){let h=i?y=>i($e(y[t.index])):t.index;Yb(h,n,e,o,s,p,!1)}}return l}function bI(t){return t.startsWith("animation")||t.startsWith("transition")}function _I(t,n,e,i){let r=t.cleanup;if(r!=null)for(let o=0;o<r.length-1;o+=2){let a=r[o];if(a===e&&r[o+1]===i){let s=n[gr],c=r[o+2];return s&&s.length>c?s[c]:null}typeof a=="string"&&(o+=2)}return null}function Yb(t,n,e,i,r,o,a){let s=n.firstCreatePass?vu(n):null,c=gu(e),l=c.length;c.push(r,o),s&&s.push(i,t,l,(l+1)*(a?-1:1))}function Cv(t,n,e,i,r,o){let a=n[e],s=n[M],l=s.data[e].outputs[i],u=a[l].subscribe(o);Yb(t.index,s,n,r,o,u,!0)}var gm=Symbol("BINDING");var Bi=new g("");function wc(t,n,e){let i=e?t.styles:null,r=e?t.classes:null,o=0;if(n!==null)for(let a=0;a<n.length;a++){let s=n[a];if(typeof s=="number")o=s;else if(o==1)r=Rs(r,s);else if(o==2){let c=s,l=n[++a];i=Rs(i,c+": "+l+";")}}e?t.styles=i:t.stylesWithoutHost=i,e?t.classes=r:t.classesWithoutHost=r}function We(t,n=0){let e=V();if(e===null)return F(t,n);let i=Ge();return ny(i,e,tt(t),n)}function Kb(t,n,e,i,r){let o=i===null?null:{"":-1},a=r(t,e);if(a!==null){let s=a,c=null,l=null;for(let d of a)if(d.resolveHostDirectives!==null){[s,c,l]=d.resolveHostDirectives(a);break}xI(t,n,e,s,o,c,l)}o!==null&&i!==null&&wI(e,i,o)}function wI(t,n,e){let i=t.localNames=[];for(let r=0;r<n.length;r+=2){let o=e[n[r+1]];if(o==null)throw new _(-301,!1);i.push(n[r],o)}}function CI(t,n,e){n.componentOffset=e,(t.components??=[]).push(n.index)}function xI(t,n,e,i,r,o,a){let s=i.length,c=null;for(let f=0;f<s;f++){let p=i[f];c===null&&Sn(p)&&(c=p,CI(t,e,f)),Ku(vc(e,n),t,p.type)}NI(e,t.data.length,s),c?.viewProvidersResolver&&c.viewProvidersResolver(c);for(let f=0;f<s;f++){let p=i[f];p.providersResolver&&p.providersResolver(p)}let l=!1,d=!1,u=mb(t,n,s,null);s>0&&(e.directiveToIndex=new Map);for(let f=0;f<s;f++){let p=i[f];if(e.mergedAttrs=Mr(e.mergedAttrs,p.hostAttrs),SI(t,e,n,u,p),MI(u,p,r),a!==null&&a.has(p)){let[y,b]=a.get(p);e.directiveToIndex.set(p.type,[u,y+e.directiveStart,b+e.directiveStart])}else(o===null||!o.has(p))&&e.directiveToIndex.set(p.type,u);p.contentQueries!==null&&(e.flags|=4),(p.hostBindings!==null||p.hostAttrs!==null||p.hostVars!==0)&&(e.flags|=64);let h=p.type.prototype;!l&&(h.ngOnChanges||h.ngOnInit||h.ngDoCheck)&&((t.preOrderHooks??=[]).push(e.index),l=!0),!d&&(h.ngOnChanges||h.ngDoCheck)&&((t.preOrderCheckHooks??=[]).push(e.index),d=!0),u++}EI(t,e,o)}function EI(t,n,e){for(let i=n.directiveStart;i<n.directiveEnd;i++){let r=t.data[i];if(e===null||!e.has(r))xv(0,n,r,i),xv(1,n,r,i),Sv(n,i,!1);else{let o=e.get(r);Ev(0,n,o,i),Ev(1,n,o,i),Sv(n,i,!0)}}}function xv(t,n,e,i){let r=t===0?e.inputs:e.outputs;for(let o in r)if(Object.hasOwn(r,o)){let a;t===0?(a=n.inputs??={},Zb(n,o)):a=n.outputs??={},a[o]??=[],a[o].push(i)}}function Ev(t,n,e,i){let r=t===0?e.inputs:e.outputs;for(let o in r)if(Object.hasOwn(r,o)){let a=r[o],s;t===0?(s=n.hostDirectiveInputs??={},Zb(n,a)):s=n.hostDirectiveOutputs??={},s[a]??=[],s[a].push(i,o)}}function Zb(t,n){n==="class"?t.flags|=8:n==="style"&&(t.flags|=16)}function Sv(t,n,e){let{attrs:i,inputs:r,hostDirectiveInputs:o}=t;if(i===null||!e&&r===null||e&&o===null||rp(t)){t.initialInputs??=[],t.initialInputs.push(null);return}let a=null,s=0;for(;s<i.length;){let c=i[s];if(c===0){s+=4;continue}else if(c===5){s+=2;continue}else if(typeof c=="number")break;if(!e&&Object.hasOwn(r,c)){let l=r[c];for(let d of l)if(d===n){a??=[],a.push(c,i[s+1]);break}}else if(e&&Object.hasOwn(o,c)){let l=o[c];for(let d=0;d<l.length;d+=2)if(l[d]===n){a??=[],a.push(l[d+1],i[s+1]);break}}s+=2}t.initialInputs??=[],t.initialInputs.push(a)}function SI(t,n,e,i,r){t.data[i]=r;let o=r.factory||(r.factory=Ci(r.type,!0)),a=new Pi(o,Sn(r),We,null);t.blueprint[i]=a,e[i]=a,DI(t,n,i,mb(t,e,r.hostVars,Nt),r)}function DI(t,n,e,i,r){let o=r.hostBindings;if(o){let a=t.hostBindingOpCodes;a===null&&(a=t.hostBindingOpCodes=[]);let s=~n.index;II(a)!=s&&a.push(s),a.push(e,i,o)}}function II(t){let n=t.length;for(;n>0;){let e=t[--n];if(typeof e=="number"&&e<0)return e}return 0}function MI(t,n,e){if(e){if(n.exportAs)for(let i=0;i<n.exportAs.length;i++)e[n.exportAs[i]]=t;Sn(n)&&(e[""]=t)}}function NI(t,n,e){t.flags|=1,t.directiveStart=n,t.directiveEnd=n+e,t.providerIndexes=n}function Xb(t,n,e,i,r,o,a,s){let c=n[M],l=c.consts,d=Lt(l,a),u=Fr(c,t,e,i,d);return o&&Kb(c,n,u,Lt(l,s),r),u.mergedAttrs=Mr(u.mergedAttrs,u.attrs),u.attrs!==null&&wc(u,u.attrs,!1),u.mergedAttrs!==null&&wc(u,u.mergedAttrs,!0),c.queries!==null&&c.queries.elementStart(c,u),u}function Qb(t,n){qv(t,n),mu(n)&&t.queries.elementEnd(n)}function TI(t,n,e,i,r,o){let a=n.consts,s=Lt(a,r),c=Fr(n,t,e,i,s);if(c.mergedAttrs=Mr(c.mergedAttrs,c.attrs),o!=null){let l=Lt(a,o);c.localNames=[];for(let d=0;d<l.length;d+=2)c.localNames.push(l[d],-1)}return c.attrs!==null&&wc(c,c.attrs,!1),c.mergedAttrs!==null&&wc(c,c.mergedAttrs,!0),n.queries!==null&&n.queries.elementStart(n,c),c}var Cp="en-US";function AI(){return typeof $localize<"u"&&$localize.locale||Cp}var Uc=new g("",{factory:()=>m(Uc,{optional:!0,skipSelf:!0})||AI()});var Jb=typeof ShadowRoot<"u",kI=typeof Document<"u";function RI(t){return Object.keys(t).map(n=>{let[e,i,r]=t[n],o={propName:e,templateName:n,isSignal:(i&Pc.SignalBased)!==0};return r&&(o.transform=r),o})}function OI(t){return Object.keys(t).map(n=>({propName:t[n],templateName:n}))}function FI(t,n,e){let i=n instanceof Oe?n:n?.injector;return i&&t.getStandaloneInjector!==null&&(i=t.getStandaloneInjector(i)||i),i?new Fi(e,i):e}function PI(t){let n=t.get(Pe,null);if(n===null)throw new _(407,!1);let e=t.get(Gb,null),i=t.get(Kt,null),r=t.get(fn,null,{optional:!0});return{rendererFactory:n,sanitizer:e,changeDetectionScheduler:i,ngReflect:!1,tracingService:r,locale:t.get(Uc,Cp)}}function LI(t,n,e){let i=e_(t);return tp(n,i,i==="svg"?pu:i==="math"?vg:e)}function VI(t){if((t&&"localName"in t&&typeof t.localName=="string"?t.localName:t?.tagName)?.toLowerCase()==="script")throw new _(905,!1)}function e_(t){return(t.selectors[0][0]||"div").toLowerCase()}var Tr=class{componentDef;ngModule;selector;componentType;ngContentSelectors;isBoundToModule;cachedInputs=null;cachedOutputs=null;get inputs(){return this.cachedInputs??=RI(this.componentDef.inputs),this.cachedInputs}get outputs(){return this.cachedOutputs??=OI(this.componentDef.outputs),this.cachedOutputs}constructor(n,e){this.componentDef=n,this.ngModule=e,this.componentType=n.type,this.selector=i0(n.selectors),this.ngContentSelectors=n.ngContentSelectors??[],this.isBoundToModule=!!e}create(n,e,i,r,o,a,s,c){se(ne.DynamicComponentStart);let l=I(null);try{let d=this.componentDef,u=FI(d,r||this.ngModule,n),f=PI(u),p=f.tracingService;return p&&p.componentCreate?p.componentCreate(Wb(d),()=>this.createComponentRef(f,u,e,i,o,a,s,c)):this.createComponentRef(f,u,e,i,o,a,s,c)}finally{I(l)}}createComponentRef(n,e,i,r,o,a,s,c){let l=this.componentDef,d=jI(r,l,a,o,c),u=n.rendererFactory.createRenderer(null,l),f=r?I0(u,r,l.encapsulation,e):LI(l,u,s??null);VI(f);let p=e.get(Bi,null),h=BI(f,()=>e.get(D,null)??jm());p&&p.addHost(h);let y=a?.some(Dv)||o?.some(T=>typeof T!="function"&&T.bindings.some(Dv)),b=pp(null,d,null,512|ub(l),null,null,n,u,e,null,tm(f,e,!0));p&&Jb&&h instanceof ShadowRoot&&Gs(b,()=>{p.removeHost(h)}),b[ue]=f,Zs(b);let N=null;try{let T=Xb(ue,b,2,"#host",()=>d.directiveRegistry,!0,0);eb(u,f,T),Nr(f,b),_b(d,b,T),N=Pt(T.index,b),r&&(N[ot]=tm(f,N[gt])),(T.flags&64)===64&&wb(d,b,T),Uy(d,T,b),Qb(d,T),i!==void 0&&zI(T,this.ngContentSelectors,i),b[De]=N[De],vp(d,b,null)}catch(T){throw N!==null&&Xu(N),Xu(b),T}finally{se(ne.DynamicComponentEnd),Xs()}return new Cc(this.componentType,b,!!y)}};function jI(t,n,e,i,r){let o=t?["ng-version","22.3.2"]:r0(n.selectors[0]),a=null,s=null,c=0;if(e)for(let u of e)c+=u[gm].requiredVars,u.create&&(u.targetIdx=0,(a??=[]).push(u)),u.update&&(u.targetIdx=0,(s??=[]).push(u));if(i)for(let u=0;u<i.length;u++){let f=i[u];if(typeof f!="function")for(let p of f.bindings){c+=p[gm].requiredVars;let h=u+1;p.create&&(p.targetIdx=h,(a??=[]).push(p)),p.update&&(p.targetIdx=h,(s??=[]).push(p))}}let l=[n];if(i)for(let u of i){let f=typeof u=="function"?u:u.type,p=Do(f);l.push(p)}return mp(0,null,HI(a,s),1,c,l,null,null,null,[o],null)}function BI(t,n){let e=t.getRootNode?.();return kI&&e instanceof Document?e.head:e&&Jb&&e instanceof ShadowRoot?e:n().head}function HI(t,n){return!t&&!n?null:e=>{if(e&1&&t)for(let i of t)i.create();if(e&2&&n)for(let i of n)i.update()}}function Dv(t){let n=t[gm].kind;return n==="input"||n==="twoWay"}var Cc=class extends $b{_rootLView;_hasInputBindings;instance;hostView;changeDetectorRef;componentType;location;previousInputValues=null;_tNode;constructor(n,e,i){super(),this._rootLView=e,this._hasInputBindings=i,this._tNode=br(e[M],ue),this.location=kr(this._tNode,e),this.instance=Pt(this._tNode.index,e)[De],this.hostView=this.changeDetectorRef=new Qn(e,void 0),this.componentType=n}setInput(n,e){this._hasInputBindings;let i=this._tNode;if(this.previousInputValues??=new Map,this.previousInputValues.has(n)&&Object.is(this.previousInputValues.get(n),e))return;let r=this._rootLView,o=gp(i,r[M],r,n,e);this.previousInputValues.set(n,e);let a=Pt(i.index,r);bp(a,1)}get injector(){return new Mn(this._tNode,this._rootLView)}destroy(){this.hostView.destroy()}onDestroy(n){this.hostView.onDestroy(n)}};function zI(t,n,e){let i=t.projection=[];for(let r=0;r<n.length;r++){let o=e[r];i.push(o!=null&&o.length?Array.from(o):null)}}var Ht=(()=>{class t{static __NG_ELEMENT_ID__=UI}return t})();function UI(){let t=Ge();return t_(t,V())}var vm=class t extends Ht{_lContainer;_hostTNode;_hostLView;constructor(n,e,i){super(),this._lContainer=n,this._hostTNode=e,this._hostLView=i}get element(){return kr(this._hostTNode,this._hostLView)}get injector(){return new Mn(this._hostTNode,this._hostLView)}get parentInjector(){let n=Om(this._hostTNode,this._hostLView);if(Zv(n)){let e=gc(n,this._hostLView),i=hc(n),r=e[M].data[i+8];return new Mn(r,e)}else return new Mn(null,this._hostLView)}clear(){for(;this.length>0;)this.remove(this.length-1)}get(n){let e=Iv(this._lContainer);return e!==null&&e[n]||null}get length(){return this._lContainer.length-Se}createEmbeddedView(n,e,i){let r,o,a;typeof i=="number"?r=i:i!=null&&(r=i.index,o=i.injector,a=i.onError);let s=Uo(this._lContainer,n.ssrId),c=n.createEmbeddedViewImpl(e||{},o,s);return a&&(c._lView[yr]=a),this.insertImpl(c,r,Li(this._hostTNode,s)),c}createComponent(n,e,i,r,o,a,s){let c,l,d=e||{};c=d.index,i=d.injector,r=d.projectableNodes,o=d.environmentInjector||d.ngModuleRef,a=d.directives,s=d.bindings,l=d.onError;let u=new Tr(Cn(n)),f=i||this.parentInjector;if(!o&&u.ngModule==null){let T=this.parentInjector.get(Oe,null);T&&(o=T)}let p=Cn(u.componentType??{}),h=Uo(this._lContainer,p?.id??null),y=h?.firstChild??null,b=u.create(f,r,y,o,a,s,this._getHostElementNamespace());return l&&(b.hostView._lView[yr]=l),this.insertImpl(b.hostView,c,Li(this._hostTNode,h)),b}_getHostElementNamespace(){if(this._hostTNode.type&2){let n=this._hostTNode.parent??this._hostLView[Ue];return n!==null&&n.type&2&&typeof n.value=="string"&&n.value.toLowerCase()==="foreignobject"?null:n?.namespace??null}return this._hostTNode.namespace}insert(n,e){return this.insertImpl(n,e,!0)}insertImpl(n,e,i){let r=n._lView;if(_g(r)){let s=this.indexOf(n);if(s!==-1)this.detach(s);else{let c=r[Ee],l=new t(c,c[Ue],c[Ee]);l.detach(l.indexOf(n))}}let o=this._adjustIndex(e),a=this._lContainer;return Or(a,r,o,i),n.attachToViewContainerRef(),ou(ju(a),o,n),n}move(n,e){return this.insert(n,e)}indexOf(n){let e=Iv(this._lContainer);return e!==null?e.indexOf(n):-1}remove(n){let e=this._adjustIndex(n,-1),i=zo(this._lContainer,e);i&&(Io(ju(this._lContainer),e),Oc(i[M],i))}detach(n){let e=this._adjustIndex(n,-1),i=zo(this._lContainer,e);return i&&Io(ju(this._lContainer),e)!=null?new Qn(i):null}_adjustIndex(n,e=0){return n??this.length+e}};function Iv(t){return t[To]}function ju(t){return t[To]||(t[To]=[])}function t_(t,n){let e,i=n[t.index];return vt(i)?e=i:(e=Ob(i,n,null,t),n[t.index]=e,fp(n,e)),n_(e,n,t,i),new vm(e,t,n)}function $I(t,n){let e=t[ce],i=e.createComment(""),r=Ft(n,t),o=e.parentNode(r);return Oi(e,o,i,e.nextSibling(r),!1),i}var n_=i_,xp=()=>!1;function GI(t,n,e){return xp(t,n,e)}function i_(t,n,e,i){if(t[En])return;let r;e.type&8?r=$e(i):r=$I(n,e),t[En]=r}function WI(t,n,e){if(t[En]&&t[Qt])return!0;let i=e[ot],r=n.index-ue;if(!i||ly(n)||By(i,r))return!1;let a=nm(i,r),s=i.data[Mc]?.[r];if(s===void 0)return!1;let[c,l]=pI(a,s);return t[En]=c,t[Qt]=l,!0}function qI(t,n,e,i){xp(t,e,n)||i_(t,n,e,i)}function r_(){n_=qI,xp=WI}var ym=class t{queryList;matches=null;constructor(n){this.queryList=n}clone(){return new t(this.queryList)}setDirty(){this.queryList.setDirty()}},bm=class t{queries;constructor(n=[]){this.queries=n}createEmbeddedView(n){let e=n.queries;if(e!==null){let i=n.contentQueries!==null?n.contentQueries[0]:e.length,r=[];for(let o=0;o<i;o++){let a=e.getByIndex(o),s=this.queries[a.indexInDeclarationView];r.push(s.clone())}return new t(r)}return null}insertView(n){this.dirtyQueriesWithMatches(n)}detachView(n){this.dirtyQueriesWithMatches(n)}finishViewCreation(n){this.dirtyQueriesWithMatches(n)}dirtyQueriesWithMatches(n){for(let e=0;e<this.queries.length;e++)Sp(n,e).matches!==null&&this.queries[e].setDirty()}},xc=class{flags;read;predicate;constructor(n,e,i=null){this.flags=e,this.read=i,typeof n=="string"?this.predicate=QI(n):this.predicate=n}},_m=class t{queries;constructor(n=[]){this.queries=n}elementStart(n,e){for(let i=0;i<this.queries.length;i++)this.queries[i].elementStart(n,e)}elementEnd(n){for(let e=0;e<this.queries.length;e++)this.queries[e].elementEnd(n)}embeddedTView(n){let e=null;for(let i=0;i<this.length;i++){let r=e!==null?e.length:0,o=this.getByIndex(i).embeddedTView(n,r);o&&(o.indexInDeclarationView=i,e!==null?e.push(o):e=[o])}return e!==null?new t(e):null}template(n,e){for(let i=0;i<this.queries.length;i++)this.queries[i].template(n,e)}getByIndex(n){return this.queries[n]}get length(){return this.queries.length}track(n){this.queries.push(n)}},wm=class t{metadata;matches=null;indexInDeclarationView=-1;crossesNgTemplate=!1;_declarationNodeIndex;_appliesToNextNode=!0;constructor(n,e=-1){this.metadata=n,this._declarationNodeIndex=e}elementStart(n,e){this.isApplyingToNode(e)&&this.matchTNode(n,e)}elementEnd(n){this._declarationNodeIndex===n.index&&(this._appliesToNextNode=!1)}template(n,e){this.elementStart(n,e)}embeddedTView(n,e){return this.isApplyingToNode(n)?(this.crossesNgTemplate=!0,this.addMatch(-n.index,e),new t(this.metadata)):null}isApplyingToNode(n){if(this._appliesToNextNode&&(this.metadata.flags&1)!==1){let e=this._declarationNodeIndex,i=n.parent;for(;i!==null&&i.type&8&&i.index!==e;)i=i.parent;return e===(i!==null?i.index:-1)}return this._appliesToNextNode}matchTNode(n,e){let i=this.metadata.predicate;if(Array.isArray(i))for(let r=0;r<i.length;r++){let o=i[r];this.matchTNodeWithReadOption(n,e,YI(e,o)),this.matchTNodeWithReadOption(n,e,lc(e,n,o,!1,!1))}else i===nn?e.type&4&&this.matchTNodeWithReadOption(n,e,-1):this.matchTNodeWithReadOption(n,e,lc(e,n,i,!1,!1))}matchTNodeWithReadOption(n,e,i){if(i!==null){let r=this.metadata.read;if(r!==null)if(r===H||r===Ht||r===B||r===nn&&e.type&4)this.addMatch(e.index,-2);else{let o=lc(e,n,r,!1,!1);o!==null&&this.addMatch(e.index,o)}else this.addMatch(e.index,i)}}addMatch(n,e){this.matches===null?this.matches=[n,e]:this.matches.push(n,e)}};function YI(t,n){let e=t.localNames;if(e!==null){for(let i=0;i<e.length;i+=2)if(e[i]===n)return e[i+1]}return null}function KI(t,n){return t.type&11?kr(t,n):t.type&4?Vc(t,n):null}function ZI(t,n,e,i){return e===-1?KI(n,t):e===-2?XI(t,n,i):Vo(t,t[M],e,n)}function XI(t,n,e){if(e===H)return kr(n,t);if(e===nn)return Vc(n,t);if(e===Ht)return t_(n,t);if(e===B)return new Mn(n,t)}function o_(t,n,e,i){let r=n[cn].queries[i];if(r.matches===null){let o=t.data,a=e.matches,s=[];for(let c=0;a!==null&&c<a.length;c+=2){let l=a[c];if(l<0)s.push(null);else{let d=o[l];s.push(ZI(n,d,a[c+1],e.metadata.read))}}r.matches=s}return r.matches}function Cm(t,n,e,i){let r=t.queries.getByIndex(e),o=r.matches;if(o!==null){let a=o_(t,n,r,e);for(let s=0;s<o.length;s+=2){let c=o[s];if(c>0)i.push(a[s/2]);else{let l=o[s+1],d=n[-c];for(let u=Se;u<d.length;u++){let f=d[u];f[$n]===f[Ee]&&Cm(f[M],f,l,i)}if(d[Mi]!==null){let u=d[Mi];for(let f=0;f<u.length;f++){let p=u[f];Cm(p[M],p,l,i)}}}}}return i}function Ep(t,n){return t[cn].queries[n].queryList}function a_(t,n,e){let i=new Nn((e&4)===4);return xg(t,n,i,i.destroy),(n[cn]??=new bm).queries.push(new ym(i))-1}function s_(t,n,e){let i=Te();return i.firstCreatePass&&(l_(i,new xc(t,n,e),-1),(n&2)===2&&(i.staticViewQueries=!0)),a_(i,V(),n)}function c_(t,n,e,i){let r=Te();if(r.firstCreatePass){let o=Ge();l_(r,new xc(n,e,i),o.index),JI(r,t),(e&2)===2&&(r.staticContentQueries=!0)}return a_(r,V(),e)}function QI(t){return t.split(",").map(n=>n.trim())}function l_(t,n,e){t.queries===null&&(t.queries=new _m),t.queries.track(new wm(n,e))}function JI(t,n){let e=t.contentQueries||(t.contentQueries=[]),i=e.length?e[e.length-1]:-1;n!==i&&e.push(t.queries.length-1,n)}function Sp(t,n){return t.queries.getByIndex(n)}function d_(t,n){let e=t[M],i=Sp(e,n);return i.crossesNgTemplate?Cm(e,t,n,[]):o_(e,t,i,n)}function u_(t,n,e){let i,r=ao(()=>{i._dirtyCounter();let o=eM(i,t);if(n&&o===void 0)throw new _(-951,!1);return o});return i=r[ze],i._dirtyCounter=be(0),i._flatValue=void 0,r}function Dp(t){return u_(!0,!1,t)}function Ip(t){return u_(!0,!0,t)}function m_(t,n){let e=t[ze];e._lView=V(),e._queryIndex=n,e._queryList=Ep(e._lView,n),e._queryList.onDirty(()=>e._dirtyCounter.update(i=>i+1))}function eM(t,n){let e=t._lView,i=t._queryIndex;if(e===void 0||i===void 0||e[P]&4)return n?void 0:it;let r=Ep(e,i),o=d_(e,i);return r.reset(o,oy),n?r.first:r._changesDetected||t._flatValue===void 0?t._flatValue=r.toArray():t._flatValue}function Hi(t){return!!t&&typeof t.then=="function"}function Mp(t){return!!t&&typeof t.subscribe=="function"}var Jn=class{};var $o=class extends Jn{injector;instance=null;constructor(n){super();let e=new Ei([...n.providers,{provide:Jn,useValue:this}],n.parent||fr(),n.debugName,new Set(["environment"]));this.injector=e,n.runEnvironmentInitializers&&e.resolveInjectorInitializers()}destroy(){this.injector.destroy()}onDestroy(n){this.injector.onDestroy(n)}};function Np(t,n,e=null){return new $o({providers:t,parent:n,debugName:e,runEnvironmentInitializers:!0}).injector}var tM=(()=>{class t{_injector;cachedInjectors=new Map;constructor(e){this._injector=e}getOrCreateStandaloneInjector(e){if(!e.standalone)return null;if(!this.cachedInjectors.has(e)){let i=Bs(!1,e.type),r=i.length>0?Np([i],this._injector,""):null;this.cachedInjectors.set(e,r)}return this.cachedInjectors.get(e)}ngOnDestroy(){try{for(let e of this.cachedInjectors.values())e!==null&&e.destroy()}finally{this.cachedInjectors.clear()}}static \u0275prov=Z({token:t,providedIn:"environment",factory:()=>new t(F(Oe))})}return t})();function Q(t){return qo(()=>{let n=p_(t),e=te(E({},n),{decls:t.decls,vars:t.vars,template:t.template,consts:t.consts||null,ngContentSelectors:t.ngContentSelectors,onPush:t.changeDetection!==Lm.Eager,directiveDefs:null,pipeDefs:null,dependencies:n.standalone&&t.dependencies||null,getStandaloneInjector:n.standalone?r=>r.get(tM).getOrCreateStandaloneInjector(e):null,getExternalStyles:null,data:t.data||{},encapsulation:t.encapsulation||tn.Emulated,styles:t.styles||it,_:null,schemas:t.schemas||null,tView:null,id:""});n.standalone&&rn("NgStandalone"),f_(e);let i=t.dependencies;return e.directiveDefs=Mv(i,nM),e.pipeDefs=Mv(i,tu),e.id=oM(e),e})}function nM(t){return Cn(t)||Do(t)}function X(t){return qo(()=>({type:t.type,bootstrap:t.bootstrap||it,declarations:t.declarations||it,imports:t.imports||it,exports:t.exports||it,transitiveCompileScopes:null,schemas:t.schemas||null,id:t.id||null}))}function iM(t,n){if(t==null)return zn;let e={};for(let i in t)if(Object.hasOwn(t,i)){let r=t[i],o,a,s,c;Array.isArray(r)?(s=r[0],o=r[1],a=r[2]??o,c=r[3]||null):(o=r,a=r,s=Pc.None,c=null),e[o]=[i,s,c],n[o]=a}return e}function rM(t){if(t==null)return zn;let n={};for(let e in t)Object.hasOwn(t,e)&&(n[t[e]]=e);return n}function L(t){return qo(()=>{let n=p_(t);return f_(n),n})}function p_(t){let n={};return{type:t.type,providersResolver:null,viewProvidersResolver:null,factory:null,hostBindings:t.hostBindings||null,hostVars:t.hostVars||0,hostAttrs:t.hostAttrs||null,contentQueries:t.contentQueries||null,declaredInputs:n,inputConfig:t.inputs||zn,exportAs:t.exportAs||null,standalone:t.standalone??!0,selectors:t.selectors||it,viewQuery:t.viewQuery||null,features:t.features||null,setInput:null,resolveHostDirectives:null,hostDirectives:null,controlDef:null,signalFormsInputPresence:null,inputs:iM(t.inputs,n),outputs:rM(t.outputs),debugInfo:null}}function f_(t){t.features?.forEach(n=>n(t))}function Mv(t,n){return t?()=>{let e=typeof t=="function"?t():t,i=[];for(let r of e){let o=n(r);o!==null&&i.push(o)}return i}:null}function oM(t){let n=0,e=typeof t.consts=="function"?"":t.consts,i=[t.selectors,t.ngContentSelectors,t.hostVars,t.hostAttrs,e,t.vars,t.decls,t.encapsulation,t.standalone,t.exportAs,JSON.stringify(t.inputs),JSON.stringify(t.outputs),Object.getOwnPropertyNames(t.type.prototype),!!t.contentQueries,!!t.viewQuery];for(let o of i.join("|"))n=Math.imul(31,n)+o.charCodeAt(0)<<0;return n+=2147483648,"c"+n}var h_=new g("");var Tp=(()=>{class t{resolve;reject;initialized=!1;done=!1;donePromise=new Promise((e,i)=>{this.resolve=e,this.reject=i});appInits=m(h_,{optional:!0})??[];injector=m(B);destroyRef=m(Ne);constructor(){}runInitializers(){if(this.initialized)return;let e=[];for(let r of this.appInits){if(this.destroyRef.destroyed)break;let o=hr(this.injector,r);if(Hi(o))e.push(o);else if(Mp(o)){let a=new Promise((s,c)=>{let l=!1,d,u=()=>{l=!0,d?.(),d=void 0},f=o.subscribe({complete:()=>{u(),s()},error:p=>{u(),c(p)}});l||(this.destroyRef.destroyed?(f?.unsubscribe?.(),u(),s()):d=this.destroyRef.onDestroy(()=>{f?.unsubscribe?.(),u(),s()}))});e.push(a)}}let i=()=>{this.done=!0,this.resolve()};if(this.destroyRef.destroyed)e.length>0&&Promise.all(e).catch(()=>{}),this.resolve();else if(e.length===0)i();else{let r=this.destroyRef.onDestroy(()=>{this.resolve()});Promise.all(e).then(()=>{r(),this.destroyRef.destroyed||i()}).catch(o=>{r(),this.destroyRef.destroyed||this.reject(o)})}this.initialized=!0}static \u0275fac=function(i){return new(i||t)};static \u0275prov=R({token:t,factory:t.\u0275fac})}return t})();function aM(t){return Object.getPrototypeOf(t.prototype).constructor}function Ie(t){let n=aM(t.type),e=!0,i=[t];for(;n&&n!==Function.prototype&&n!==Object.prototype;){let r,o=Object.hasOwn(n,Eo)?n[Eo]:void 0,a=Object.hasOwn(n,So)?n[So]:void 0;if(Sn(t))r=o??a;else{if(o&&t.selectors&&t.selectors.length>0)throw new _(903,!1);r=o??a}if(r){if(e){i.push(r);let c=t;c.inputs=Bu(t.inputs),c.declaredInputs=Bu(t.declaredInputs),c.outputs=Bu(t.outputs);let l=r.hostBindings;l&&uM(t,l);let d=r.viewQuery,u=r.contentQueries;d&&lM(t,d),u&&dM(t,u),sM(t,r),tg(t.outputs,r.outputs);let f=r.data?.animation;if(f){let p=t.data??={};p.animation=(p.animation||[]).concat(f)}}let s=r.features;if(s)for(let c=0;c<s.length;c++){let l=s[c];l&&l.ngInherit&&l(t),l===Ie&&(e=!1)}}n=Object.getPrototypeOf(n)}cM(i)}function sM(t,n){for(let e in n.inputs){if(!Object.hasOwn(n.inputs,e)||Object.hasOwn(t.inputs,e))continue;let i=n.inputs[e];i!==void 0&&(t.inputs[e]=i,t.declaredInputs[e]=n.declaredInputs[e])}}function cM(t){let n=0,e=null;for(let i=t.length-1;i>=0;i--){let r=t[i];r.hostVars=n+=r.hostVars,r.hostAttrs=Mr(r.hostAttrs,e=Mr(e,r.hostAttrs))}}function Bu(t){return t===zn?{}:t===it?[]:t}function lM(t,n){let e=t.viewQuery;e?t.viewQuery=(i,r)=>{n(i,r),e(i,r)}:t.viewQuery=n}function dM(t,n){let e=t.contentQueries;e?t.contentQueries=(i,r,o)=>{n(i,r,o),e(i,r,o)}:t.contentQueries=n}function uM(t,n){let e=t.hostBindings;e?t.hostBindings=(i,r)=>{n(i,r),e(i,r)}:t.hostBindings=n}function g_(t,n,e,i,r,o,a,s){if(e.firstCreatePass){t.mergedAttrs=Mr(t.mergedAttrs,t.attrs);let d=t.tView=mp(2,t,r,o,a,e.directiveRegistry,e.pipeRegistry,null,e.schemas,e.consts,null);e.queries!==null&&(e.queries.template(e,t),d.queries=e.queries.embeddedTView(t))}s&&(t.flags|=s),_r(t,!1);let c=v_(e,n,t,i);tc()&&dp(e,n,c,t),Nr(c,n);let l=Ob(c,n,c,t);n[i+ue]=l,fp(n,l),GI(l,t,n)}function mM(t,n,e,i,r,o,a,s,c,l,d){let u=e+ue,f;return n.firstCreatePass?(f=Fr(n,u,4,a||null,s||null),bu()&&Kb(n,t,f,Lt(n.consts,l),Cb),qv(n,f)):f=n.data[u],g_(f,t,n,e,i,r,o,c),Ao(f)&&hb(n,t,f),l!=null&&Lc(t,f,d),f}function Go(t,n,e,i,r,o,a,s,c,l,d){let u=e+ue,f;if(n.firstCreatePass){if(f=Fr(n,u,4,a||null,s||null),l!=null){let p=Lt(n.consts,l);f.localNames=[];for(let h=0;h<p.length;h+=2)f.localNames.push(p[h],-1)}}else f=n.data[u];return g_(f,t,n,e,i,r,o,c),l!=null&&Lc(t,f,d),f}function ti(t,n,e,i,r,o,a,s){let c=V(),l=Te(),d=Lt(l.consts,o);return mM(c,l,t,n,e,i,r,d,void 0,a,s),ti}var v_=y_;function y_(t,n,e,i){return Dn(!0),n[ce].createComment("")}function pM(t,n,e,i){let r=!Tc(n,e);Dn(r);let o=n[ot]?.data[vy]?.[i]??null;if(o!==null&&e.tView!==null&&e.tView.ssrId===null&&(e.tView.ssrId=o),r)return y_(t,n);let a=n[ot],s=jc(a,t,n,e);Nc(a,i,s);let c=Ym(a,i),l=Bc(c,s);if(l==null)throw new _(-502,!1);return l}function b_(){v_=pM}var It=(function(t){return t[t.NOT_STARTED=0]="NOT_STARTED",t[t.IN_PROGRESS=1]="IN_PROGRESS",t[t.COMPLETE=2]="COMPLETE",t[t.FAILED=3]="FAILED",t})(It||{}),Nv=0,fM=1,Fe=(function(t){return t[t.Placeholder=0]="Placeholder",t[t.Loading=1]="Loading",t[t.Complete=2]="Complete",t[t.Error=3]="Error",t})(Fe||{});var hM=0,ea=1;var gM=4,vM=5;var yM=7,Ir=8,bM=9,Ap=(function(t){return t[t.Manual=0]="Manual",t[t.Playthrough=1]="Playthrough",t})(Ap||{});function pc(t,n){let e=wM(t),i=n[e];if(i!==null){for(let r of i)r();n[e]=null}}function _M(t){pc(1,t),pc(0,t),pc(2,t)}function wM(t){let n=gM;return t===1?n=vM:t===2&&(n=bM),n}function __(t){return t+1}function Pr(t,n){let e=t[M],i=__(n.index);return t[i]}function ta(t,n){let e=__(n.index);return t.data[e]}function CM(t,n,e){let i=n[M],r=ta(i,e);switch(t){case Fe.Complete:return r.primaryTmplIndex;case Fe.Loading:return r.loadingTmplIndex;case Fe.Error:return r.errorTmplIndex;case Fe.Placeholder:return r.placeholderTmplIndex;default:return null}}function Tv(t,n){return n===Fe.Placeholder?t.placeholderBlockConfig?.[Nv]??null:n===Fe.Loading?t.loadingBlockConfig?.[Nv]??null:null}function xM(t){return t.loadingBlockConfig?.[fM]??null}function Av(t,n){if(!t||t.length===0)return n;let e=new Set(t);for(let i of n)e.add(i);return t.length===e.size?t:Array.from(e)}function EM(t,n){let e=n.primaryTmplIndex+ue;return br(t,e)}var SM=(()=>{class t{cachedInjectors=new Map;getOrCreateInjector(e,i,r,o){if(!this.cachedInjectors.has(e)){let a=r.length>0?Np(r,i,o):null;this.cachedInjectors.set(e,a)}return this.cachedInjectors.get(e)}ngOnDestroy(){try{for(let e of this.cachedInjectors.values())e!==null&&e.destroy()}finally{this.cachedInjectors.clear()}}static \u0275prov=Z({token:t,providedIn:"environment",factory:()=>new t})}return t})();var w_=new g("");function Hu(t,n,e){return t.get(SM).getOrCreateInjector(n,t,e,"")}function DM(t,n,e){if(t instanceof Fi){let r=t.injector,o=t.parentInjector,a=Hu(o,n,e);return new Fi(r,a)}let i=t.get(Oe);if(i!==t){let r=Hu(i,n,e);return new Fi(t,r)}return Hu(t,n,e)}function Ri(t,n,e,i=!1){let r=e[Ee],o=r[M];if(Gn(r))return;let a=Pr(r,n),s=a[ea],c=a[yM];if(!(c!==null&&t<c)&&kv(s,t)&&kv(a[hM]??-1,t)){let l=ta(o,n),u=!i&&!0&&(xM(l)!==null||Tv(l,Fe.Loading)!==null||Tv(l,Fe.Placeholder))?NM:MM;try{u(t,a,e,n,r)}catch(f){if(V()===r)throw f;try{yp(r,f)}catch(p){hp(r,p)}}}}function IM(t,n){let e=t[Qt]?.findIndex(r=>r.data[wy]===n[ea])??-1;return{dehydratedView:e>-1?t[Qt][e]:null,dehydratedViewIx:e}}function MM(t,n,e,i,r){se(ne.DeferBlockStateStart);let o=CM(t,r,i);if(o!==null){n[ea]=t;let a=r[M],s=o+ue,c=br(a,s),l=0;_p(e,l);let d;if(t===Fe.Complete){let h=ta(a,i),y=h.providers;y&&y.length>0&&(d=DM(r[gt],h,y))}let{dehydratedView:u,dehydratedViewIx:f}=IM(e,n),p=Rr(r,c,null,{injector:d,dehydratedView:u});if(Or(e,p,l,Li(c,u)),Us(p),f>-1&&e[Qt]?.splice(f,1),(t===Fe.Complete||t===Fe.Error)&&Array.isArray(n[Ir])){for(let h of n[Ir])h();n[Ir]=null}}se(ne.DeferBlockStateEnd)}function kv(t,n){return t<n}function Rv(t,n,e){t.loadingPromise.then(()=>{t.loadingState===It.COMPLETE?Ri(Fe.Complete,n,e):t.loadingState===It.FAILED&&Ri(Fe.Error,n,e)})}var NM=null;function TM(t,n){return n[gt].get(w_,null,{optional:!0})?.behavior!==Ap.Manual}var kp=new g("");var kn=new g("");function C_(){wd(t=>{let n="";throw new _(-600,n)})}var AM=10;var qe=(()=>{class t{_runningTick=!1;_destroyed=!1;_destroyListeners=[];_views=[];internalErrorHandler=m(In);afterRenderManager=m(Rc);zonelessEnabled=m(Fo);rootEffectScheduler=m(ic);dirtyFlags=0;tracingSnapshot=null;allTestViews=new Set;autoDetectTestViews=new Set;includeAllTestViews=!1;afterTick=new x;get allViews(){return[...(this.includeAllTestViews?this.allTestViews:this.autoDetectTestViews).keys(),...this._views]}get destroyed(){return this._destroyed}componentTypes=[];components=[];internalPendingTask=m(Kn);get isStable(){return this.internalPendingTask.hasPendingTasksObservable.pipe(fe(e=>!e))}constructor(){m(fn,{optional:!0})}whenStable(){let e;return new Promise(i=>{e=this.isStable.subscribe({next:r=>{r&&i()}})}).finally(()=>{e.unsubscribe()})}_injector=m(Oe);_rendererFactory=null;get injector(){return this._injector}bootstrap(e,i){return this.bootstrapImpl(e,i)}bootstrapImpl(e,i,r=B.NULL){return this._injector.get(k).run(()=>{if(se(ne.BootstrapComponentStart),!this._injector.get(Tp).done){let N="";throw new _(405,N)}let s=Cn(e),c=this._injector.get(Jn),l=new Tr(s,c);this.componentTypes.push(e);let{hostElement:d,directives:u,bindings:f}=kM(i),p=d||l.selector,h=l.create(r,[],p,c.injector,u,f),y=h.location.nativeElement,b=h.injector.get(kp,null);return b?.registerApplication(y),h.onDestroy(()=>{this.detachView(h.hostView),Lo(this.components,h),b?.unregisterApplication(y)}),this._loadComponent(h),se(ne.BootstrapComponentEnd,h),h})}tick(){this.zonelessEnabled||(this.dirtyFlags|=1),this._tick()}_tick(){se(ne.ChangeDetectionStart),this.tracingSnapshot!==null?this.tracingSnapshot.run(kc.CHANGE_DETECTION,this.tickImpl):this.tickImpl()}tickImpl=()=>{if(this._runningTick)throw se(ne.ChangeDetectionEnd),new _(101,!1);let e=I(null);try{this._runningTick=!0,this.synchronize()}finally{this._runningTick=!1,this.tracingSnapshot?.dispose(),this.tracingSnapshot=null,I(e),this.afterTick.next(),se(ne.ChangeDetectionEnd)}};synchronize(){this._rendererFactory===null&&!this._injector.destroyed&&(this._rendererFactory=this._injector.get(Pe,null,{optional:!0}));let e=0;for(;this.dirtyFlags!==0&&e++<AM;){se(ne.ChangeDetectionSyncStart);try{this.synchronizeOnce()}finally{se(ne.ChangeDetectionSyncEnd)}}}synchronizeOnce(){this.dirtyFlags&16&&(this.dirtyFlags&=-17,this.rootEffectScheduler.flush());let e=!1;if(this.dirtyFlags&7){let i=!!(this.dirtyFlags&1);this.dirtyFlags&=-8,this.dirtyFlags|=8;for(let{_lView:r}of this.allViews){if(!i&&!ko(r))continue;let o=i&&!this.zonelessEnabled?0:1;Tb(r,o),e=!0}if(this.dirtyFlags&=-5,this.syncDirtyFlagsWithViews(),this.dirtyFlags&23)return}e||(this._rendererFactory?.begin?.(),this._rendererFactory?.end?.()),this.dirtyFlags&8&&(this.dirtyFlags&=-9,this.afterRenderManager.execute()),this.syncDirtyFlagsWithViews()}syncDirtyFlagsWithViews(){if(this.allViews.some(({_lView:e})=>ko(e))){this.dirtyFlags|=2;return}else this.dirtyFlags&=-8}attachView(e){let i=e;this._views.push(i),i.attachToAppRef(this)}detachView(e){let i=e;Lo(this._views,i),i.detachFromAppRef()}_loadComponent(e){this.attachView(e.hostView);try{this.tick()}catch(r){this.internalErrorHandler(r)}this.components.push(e),this._injector.get(kn,[]).forEach(r=>r(e))}ngOnDestroy(){if(!this._destroyed)try{this._destroyListeners.forEach(e=>e()),this._views.slice().forEach(e=>e.destroy())}finally{this._destroyed=!0,this._views=[],this._destroyListeners=[]}}onDestroy(e){return this._destroyListeners.push(e),()=>Lo(this._destroyListeners,e)}destroy(){if(this._destroyed)throw new _(406,!1);let e=this._injector;e.destroy&&!e.destroyed&&e.destroy()}get viewCount(){return this._views.length}static \u0275fac=function(i){return new(i||t)};static \u0275prov=R({token:t,factory:t.\u0275fac})}return t})();function kM(t){return t===void 0||typeof t=="string"||t instanceof Element?{hostElement:t}:t}function Lo(t,n){let e=t.indexOf(n);e>-1&&t.splice(e,1)}function x_(t,n,e){let i=n[gt],r=n[M];if(t.loadingState!==It.NOT_STARTED)return t.loadingPromise??Promise.resolve();let o=Pr(n,e),a=EM(r,t);t.loadingState=It.IN_PROGRESS,pc(1,o);let s=t.dependencyResolverFn,c=i.get(Cr).add();return s?(t.loadingPromise=Promise.allSettled(s()).then(l=>{let d=!1,u=null,f=[],p=[];for(let h=0;h<l.length;h++){let y=l[h];if(y.status==="fulfilled"){let b=y.value,N=Cn(b)||Do(b);if(N)f.push(N);else{let T=tu(b);T&&p.push(T)}}else{d=!0,u=y.reason instanceof Error?y.reason:new Error(String(y.reason));break}}if(d){if(t.loadingState=It.FAILED,t.errorTmplIndex===null){let y="",b=new _(-750,y);hp(n,b)}}else{t.loadingState=It.COMPLETE;let h=a.tView;if(f.length>0){h.directiveRegistry=Av(h.directiveRegistry,f);let y=f.map(N=>N.type),b=Bs(!1,...y);t.providers=b}p.length>0&&(h.pipeRegistry=Av(h.pipeRegistry,p))}}),t.loadingPromise.finally(()=>{t.loadingPromise=null,c()})):(t.loadingPromise=Promise.resolve().then(()=>{t.loadingPromise=null,t.loadingState=It.COMPLETE,c()}),t.loadingPromise)}function RM(t,n,e){let i=n[M],r=n[e.index];if(!TM(t,n))return;let o=Pr(n,e),a=ta(i,e);switch(_M(o),a.loadingState){case It.NOT_STARTED:Ri(Fe.Loading,e,r),x_(a,n,e),a.loadingState===It.IN_PROGRESS&&Rv(a,e,r);break;case It.IN_PROGRESS:Ri(Fe.Loading,e,r),Rv(a,e,r);break;case It.COMPLETE:Ri(Fe.Complete,e,r);break;case It.FAILED:Ri(Fe.Error,e,r);break;default:}}async function E_(t,n,e){let i=t.get(Zo);if(i.hydrating.has(n))return;let{parentBlockPromise:o,hydrationQueue:a}=ED(n,t);if(a.length===0)return;PM(i,a),o!==null&&await o;let s=a[0];i.has(s)?await Ov(t,a,e):i.awaitParentBlock(s,async()=>await Ov(t,a,e))}async function Ov(t,n,e){let i=t.get(Zo),r=i.hydrating,o=t.get(Kn),a=o.add(),s=n[n.length-1];try{for(let d=0;d<n.length;d++){let u=n[d],f=i.get(u);if(f!=null){if(await VM(f),await LM(t),OM(f)){uI(f),Fv(n.slice(d),i);break}r.get(u)?.resolve()}else{FM(d,n,i),Fv(n.slice(d),i);break}}await r.get(s)?.promise}finally{o.remove(a)}e&&e(n);let c=t.get(qe),l=i.get(s);o.hasPendingTasks&&(await c.whenStable(),c.destroyed)||mI(l,n,i,c)}function OM(t){return Pr(t.lView,t.tNode)[ea]===Fe.Error}function FM(t,n,e){let i=t-1,r=i>-1?e.get(n[i]):null;r&&zc(r.lContainer)}function Fv(t,n){let e=n.hydrating;for(let i of t)e.get(i)?.reject();n.cleanup(t)}function PM(t,n){for(let e of n)t.hydrating.set(e,Mu())}function LM(t){return new Promise(n=>dt(n,{injector:t}))}async function VM(t){let{tNode:n,lView:e}=t,i=Pr(e,n);return new Promise(r=>{jM(i,r),RM(2,e,n)})}function jM(t,n){Array.isArray(t[Ir])||(t[Ir]=[]),t[Ir].push(n)}function we(t,n,e,i){let r=V(),o=Ai();if(pn(r,o,n)){let a=Te(),s=Qs();O0(s,r,t,n,e,i)}return we}var xm=class{destroy(n){}updateValue(n,e){}swap(n,e){let i=Math.min(n,e),r=Math.max(n,e),o=this.detach(r);if(r-i>1){let a=this.detach(i);this.attach(i,o),this.attach(r,a)}else this.attach(i,o)}move(n,e){this.attach(e,this.detach(n))}};function zu(t,n,e,i,r){return t===e&&Object.is(n,i)?1:Object.is(r(t,n),r(e,i))?-1:0}function BM(t,n,e,i){let r,o,a=0,s=t.length-1,c=void 0;if(Array.isArray(n)){I(i);let l=n.length-1;for(I(null);a<=s&&a<=l;){let d=t.at(a),u=n[a],f=zu(a,d,a,u,e);if(f!==0){f<0&&t.updateValue(a,u),a++;continue}let p=t.at(s),h=n[l],y=zu(s,p,l,h,e);if(y!==0){y<0&&t.updateValue(s,h),s--,l--;continue}let b=e(a,d),N=e(s,p),T=e(a,u);if(Object.is(T,N)){let Le=e(l,h);Object.is(Le,b)?(t.swap(a,s),t.updateValue(s,h),l--,s--):t.move(s,a),t.updateValue(a,u),a++;continue}if(r??=new Ec,o??=Lv(t,a,s,e),Em(t,r,a,T))t.updateValue(a,u),a++,s++;else if(o.has(T))r.set(b,t.detach(a)),s--;else{let Le=t.create(a,n[a]);t.attach(a,Le),a++,s++}}for(;a<=l;)Pv(t,r,e,a,n[a]),a++}else if(n!=null){I(i);let l=n[Symbol.iterator],d=typeof l=="function"?l.call(n):null;if(I(null),d===null)throw new _(-957,!1);let u=d.next();for(;!u.done&&a<=s;){let f=t.at(a),p=u.value,h=zu(a,f,a,p,e);if(h!==0)h<0&&t.updateValue(a,p),a++,u=d.next();else{r??=new Ec,o??=Lv(t,a,s,e);let y=e(a,p);if(Em(t,r,a,y))t.updateValue(a,p),a++,s++,u=d.next();else if(!o.has(y))t.attach(a,t.create(a,p)),a++,s++,u=d.next();else{let b=e(a,f);r.set(b,t.detach(a)),s--}}}for(;!u.done;)Pv(t,r,e,t.length,u.value),u=d.next()}for(;a<=s;)t.destroy(t.detach(s--));r?.forEach(l=>{t.destroy(l)})}function Em(t,n,e,i){return n!==void 0&&n.has(i)?(t.attach(e,n.get(i)),n.delete(i),!0):!1}function Pv(t,n,e,i,r){if(Em(t,n,i,e(i,r)))t.updateValue(i,r);else{let o=t.create(i,r);t.attach(i,o)}}function Lv(t,n,e,i){let r=new Set;for(let o=n;o<=e;o++)r.add(i(o,t.at(o)));return r}var Ec=class{kvMap=new Map;_vMap=void 0;has(n){return this.kvMap.has(n)}delete(n){if(!this.has(n))return!1;let e=this.kvMap.get(n);return this._vMap!==void 0&&this._vMap.has(e)?(this.kvMap.set(n,this._vMap.get(e)),this._vMap.delete(e)):this.kvMap.delete(n),!0}get(n){return this.kvMap.get(n)}set(n,e){if(this.kvMap.has(n)){let i=this.kvMap.get(n);this._vMap===void 0&&(this._vMap=new Map);let r=this._vMap;for(;r.has(i);)i=r.get(i);r.set(i,e)}else this.kvMap.set(n,e)}forEach(n){for(let[e,i]of this.kvMap)if(n(i,e),this._vMap!==void 0){let r=this._vMap;for(;r.has(i);)i=r.get(i),n(i,e)}}};function le(t,n,e,i,r,o,a,s){rn("NgControlFlow");let c=V(),l=Te(),d=Lt(l.consts,o);return Go(c,l,t,n,e,i,r,d,256,a,s),Rp}function Rp(t,n,e,i,r,o,a,s){return rn("NgControlFlow"),HM(t,n,e,i,r,o,a,s),Rp}function HM(t,n,e,i,r,o,a,s){let c=V(),l=Te(),d=Lt(l.consts,o);Go(c,l,t,n,e,i,r,d,512,a,s)}function de(t,n){rn("NgControlFlow");let e=V(),i=Ai(),r=e[i]!==Nt?e[i]:-1,o=r!==-1?Sc(e,ue+r):void 0,a=0;if(pn(e,i,t)){let s=I(null);try{if(o!==void 0&&_p(o,a),t!==-1){let c=ue+t,l=Sc(e,c),d=Mm(e[M],c),u=zb(l,d,e),f=Rr(e,d,n,{dehydratedView:u});Or(l,f,a,Li(d,u))}}finally{I(s)}}else if(o!==void 0){let s=Fb(o,a);s!==void 0&&(s[De]=n)}}var Sm=class{lContainer;$implicit;$index;constructor(n,e,i){this.lContainer=n,this.$implicit=e,this.$index=i}get $count(){return this.lContainer.length-Se}};var Dm=class{hasEmptyBlock;trackByFn;liveCollection;constructor(n,e,i){this.hasEmptyBlock=n,this.trackByFn=e,this.liveCollection=i}};function $c(t,n,e,i,r,o,a,s,c,l,d,u,f){rn("NgControlFlow");let p=V(),h=Te(),y=c!==void 0,b=V(),N=s?a.bind(b[Be][De]):a,T=new Dm(y,N);b[ue+t]=T,Go(p,h,t+1,n,e,i,r,Lt(h.consts,o),256),y&&Go(p,h,t+2,c,l,d,u,Lt(h.consts,f),512)}var Im=class extends xm{lContainer;hostLView;templateTNode;operationsCounter=void 0;needsIndexUpdate=!1;constructor(n,e,i){super(),this.lContainer=n,this.hostLView=e,this.templateTNode=i}get length(){return this.lContainer.length-Se}at(n){return this.getLView(n)[De].$implicit}attach(n,e){let i=e[ot];this.needsIndexUpdate||=n!==this.length,Or(this.lContainer,e,n,Li(this.templateTNode,i)),zM(this.lContainer,n)}detach(n){return this.needsIndexUpdate||=n!==this.length-1,UM(this.lContainer,n),$M(this.lContainer,n)}create(n,e){let i=Uo(this.lContainer,this.templateTNode.tView.ssrId);return Rr(this.hostLView,this.templateTNode,new Sm(this.lContainer,e,n),{dehydratedView:i})}destroy(n){Oc(n[M],n)}updateValue(n,e){this.getLView(n)[De].$implicit=e}reset(){this.needsIndexUpdate=!1}updateIndexes(){if(this.needsIndexUpdate)for(let n=0;n<this.length;n++)this.getLView(n)[De].$index=n}getLView(n){return GM(this.lContainer,n)}};function Gc(t){let n=I(null),e=dn();try{let i=V(),r=i[M],o=i[e],a=e+1,s=Sc(i,a);if(o.liveCollection===void 0){let l=Mm(r,a);o.liveCollection=new Im(s,i,l)}else o.liveCollection.reset();let c=o.liveCollection;if(BM(c,t,o.trackByFn,n),c.updateIndexes(),o.hasEmptyBlock){let l=Ai(),d=c.length===0;if(pn(i,l,d)){let u=e+2,f=Sc(i,u);if(d){let p=Mm(r,u),h=zb(f,p,i),y=Rr(i,p,void 0,{dehydratedView:h});Or(f,y,0,Li(p,h))}else r.firstUpdatePass&&Hc(f),_p(f,0)}}}finally{I(n)}}function Sc(t,n){return t[n]}function zM(t,n){if(t.length<=Se)return;let e=Se+n,i=t[e];i&&u0(i)}function UM(t,n){if(t.length<=Se)return;let e=Se+n,i=t[e];i&&d0(i)}function $M(t,n){return zo(t,n)}function GM(t,n){return Fb(t,n)}function Mm(t,n){return br(t,n)}function Ye(t,n,e){let i=V(),r=Ai();if(pn(i,r,n)){let o=Te(),a=Qs();A0(a,i,t,n,i[ce],e)}return Ye}function Nm(t,n,e,i,r){gp(n,t,e,r?"class":"style",i)}function w(t,n,e,i){let r=V(),o=r[M],a=t+ue,s=o.firstCreatePass?Xb(a,r,2,n,Cb,bu(),e,i):o.data[a];if(ln(s)){let c=r[Xt].tracingService;if(c&&c.componentCreate){let l=o.data[s.directiveStart+s.componentOffset];return c.componentCreate(Wb(l),()=>(Vv(t,n,r,s,i),w))}}return Vv(t,n,r,s,i),w}function Vv(t,n,e,i,r){if(xb(i,e,t,n,Op),Ao(i)){let o=e[M];hb(o,e,i),Uy(o,i,e)}r!=null&&Lc(e,i)}function C(){let t=Te(),n=Ge(),e=Eb(n);return t.firstCreatePass&&Qb(t,e),_u(e)&&wu(),yu(),e.classesWithoutHost!=null&&$S(e)&&Nm(t,e,V(),e.classesWithoutHost,!0),e.stylesWithoutHost!=null&&GS(e)&&Nm(t,e,V(),e.stylesWithoutHost,!1),C}function Ke(t,n,e,i){return w(t,n,e,i),C(),Ke}function Ze(t,n,e,i){let r=V(),o=r[M],a=t+ue,s=o.firstCreatePass?TI(a,o,2,n,e,i):o.data[a];return xb(s,r,t,n,Op),i!=null&&Lc(r,s),Ze}function nt(){let t=Ge(),n=Eb(t);return _u(n)&&wu(),yu(),nt}function zt(t,n,e,i){return Ze(t,n,e,i),nt(),zt}var Op=(t,n,e,i,r)=>(Dn(!0),tp(n[ce],i,ec()));function WM(t,n,e,i,r){let o=!Tc(n,e);if(Dn(o),o)return tp(n[ce],i,ec());let a=n[ot],s=jc(a,t,n,e);if(jy(a,r)){let c=ji(s);Nc(a,r,c)}if(a){if(s==null)throw new _(-502,!1);if(s.nodeType!==Node.ELEMENT_NODE)throw new _(-500,!1);(sy(e)||cy(s))&&ln(e)&&(Dg(e),Jy(s))}return s}function S_(){Op=WM}var qM=(t,n,e,i,r)=>(Dn(!0),Xy(n[ce],""));function YM(t,n,e,i,r){let o,a=!Tc(n,e);if(Dn(a),a)return Xy(n[ce],"");let s=n[ot],c=jc(s,t,n,e),l=CD(s,r);if(Nc(s,r,c),o=Bc(l,c),o==null)throw new _(-502,!1);return o}function D_(){qM=YM}function zi(){return V()}function hn(t,n,e){let i=V(),r=Ai();if(pn(i,r,n)){let o=Te(),a=Qs();yb(a,i,t,n,i[ce],e)}return hn}function me(t,n,e){let i=V(),r=Te(),o=Ge();return KM(r,i,i[ce],o,t,n,e),me}function Wc(t,n,e){let i=V(),r=Te(),o=Ge();return(o.type&3||e)&&qb(o,r,i,e,i[ce],t,n,mc(o,i,n)),Wc}function KM(t,n,e,i,r,o,a){let s=!0,c=null;if((i.type&3||a)&&(c??=mc(i,n,o),qb(i,t,n,a,e,r,o,c)&&(s=!1)),s){let l=i.outputs?.[r],d=i.hostDirectiveOutputs?.[r];if(d&&d.length)for(let u=0;u<d.length;u+=2){let f=d[u],p=d[u+1];c??=mc(i,n,o),Cv(i,n,f,p,r,c)}if(l&&l.length)for(let u of l)c??=mc(i,n,o),Cv(i,n,u,r,r,c)}}function Me(t=1){return Vg(t)}function ZM(t,n){let e=null,i=QD(t);for(let r=0;r<n.length;r++){let o=n[r];if(o==="*"){e=r;continue}if(i===null?ib(t,o,!0):t0(i,o))return r}return e}function Xe(t){let n=V()[Be][Ue];if(!n.projection){let e=t?t.length:1,i=n.projection=sg(e,null),r=i.slice(),o=n.child;for(;o!==null;){if(o.type!==128){let a=t?ZM(o,t):0;a!==null&&(r[a]?r[a].projectionNext=o:i[a]=o,r[a]=o)}o=o.next}}}function re(t,n=0,e,i,r,o){let a=V(),s=Te(),c=i?t+1:null;c!==null&&Go(a,s,c,i,r,o,null,e);let l=Fr(s,ue+t,16,null,e||null);l.projection===null&&(l.projection=n),Eu();let u=!a[ot]||Ws();a[Be][Ue].projection[l.projection]===null&&c!==null?XM(a,s,c):u&&!Xo(l)&&w0(s,a,l)}function XM(t,n,e){let i=ue+e,r=n.data[i],o=t[i],a=Uo(o,r.tView.ssrId),s=Rr(t,r,void 0,{dehydratedView:a});Or(o,s,0,Li(r,a))}function ni(t,n,e,i){return c_(t,n,e,i),ni}function Ut(t,n,e){return s_(t,n,e),Ut}function J(t){let n=V(),e=Te(),i=Ks();Ro(i+1);let r=Sp(e,i);if(t.dirty&&bg(n)===((r.metadata.flags&2)===2)){if(r.matches===null)t.reset([]);else{let o=d_(n,i);t.reset(o,oy),t.notifyOnChanges()}return!0}return!1}function ee(){return Ep(V(),Ks())}function qc(t,n,e,i,r){return m_(n,c_(t,e,i,r)),qc}function Yc(t,n,e,i){return m_(t,s_(n,e,i)),Yc}function Kc(t=1){Ro(Ks()+t)}function Zc(t){let n=Mg();return yg(n,ue+t)}function ac(t,n){return t<<17|n<<2}function Vi(t){return t>>17&32767}function QM(t){return(t&2)==2}function JM(t,n){return t&131071|n<<17}function Tm(t){return t|2}function Ar(t){return(t&131068)>>2}function Uu(t,n){return t&-131069|n<<2}function eN(t){return(t&1)===1}function Am(t){return t|1}function tN(t,n,e,i,r,o){let a=o?n.classBindings:n.styleBindings,s=Vi(a),c=Ar(a);t[i]=e;let l=!1,d;if(Array.isArray(e)){let u=e;d=u[1],(d===null||pr(u,d)>0)&&(l=!0)}else d=e;if(r)if(c!==0){let f=Vi(t[s+1]);t[i+1]=ac(f,s),f!==0&&(t[f+1]=Uu(t[f+1],i)),t[s+1]=JM(t[s+1],i)}else t[i+1]=ac(s,0),s!==0&&(t[s+1]=Uu(t[s+1],i)),s=i;else t[i+1]=ac(c,0),s===0?s=i:t[c+1]=Uu(t[c+1],i),c=i;l&&(t[i+1]=Tm(t[i+1])),jv(t,d,i,!0),jv(t,d,i,!1),nN(n,d,t,i,o),a=ac(s,c),o?n.classBindings=a:n.styleBindings=a}function nN(t,n,e,i,r){let o=r?t.residualClasses:t.residualStyles;o!=null&&typeof n=="string"&&pr(o,n)>=0&&(e[i+1]=Am(e[i+1]))}function jv(t,n,e,i){let r=t[e+1],o=n===null,a=i?Vi(r):Ar(r),s=!1;for(;a!==0&&(s===!1||o);){let c=t[a],l=t[a+1];iN(c,n)&&(s=!0,t[a+1]=i?Am(l):Tm(l)),a=i?Vi(l):Ar(l)}s&&(t[e+1]=i?Tm(r):Am(r))}function iN(t,n){return t===null||n==null||(Array.isArray(t)?t[1]:t)===n?!0:Array.isArray(t)&&typeof n=="string"?pr(t,n)>=0:!1}var en={textEnd:0,key:0,keyEnd:0,value:0,valueEnd:0};function rN(t){return t.substring(en.key,en.keyEnd)}function oN(t){return aN(t),I_(t,M_(t,0,en.textEnd))}function I_(t,n){let e=en.textEnd;return e===n?-1:(n=en.keyEnd=sN(t,en.key=n,e),M_(t,n,e))}function aN(t){en.key=0,en.keyEnd=0,en.value=0,en.valueEnd=0,en.textEnd=t.length}function M_(t,n,e){for(;n<e&&t.charCodeAt(n)<=32;)n++;return n}function sN(t,n,e){for(;n<e&&t.charCodeAt(n)>32;)n++;return n}function ae(t,n){return lN(t,n,null,!0),ae}function Rn(t){dN(gN,cN,t,!0)}function cN(t,n){for(let e=oN(n);e>=0;e=I_(n,e))Vs(t,rN(n),!0)}function lN(t,n,e,i){let r=V(),o=Te(),a=qs(2);if(o.firstUpdatePass&&T_(o,t,a,i),n!==Nt&&pn(r,a,n)){let s=o.data[dn()];A_(o,s,r,r[ce],t,r[a+1]=yN(n,e),i,a)}}function dN(t,n,e,i){let r=Te(),o=qs(2);r.firstUpdatePass&&T_(r,null,o,i);let a=V();if(e!==Nt&&pn(a,o,e)){let s=r.data[dn()];if(k_(s,i)&&!N_(r,o)){let c=i?s.classesWithoutHost:s.stylesWithoutHost;c!==null&&(e=Rs(c,e||"")),Nm(r,s,a,e,i)}else vN(r,s,a,a[ce],a[o+1],a[o+1]=hN(t,n,e),i,o)}}function N_(t,n){return n>=t.expandoStartIndex}function T_(t,n,e,i){let r=t.data;if(r[e+1]===null){let o=r[dn()],a=N_(t,e);k_(o,i)&&n===null&&!a&&(n=!1),n=uN(r,o,n,i),tN(r,o,n,e,a,i)}}function uN(t,n,e,i){let r=Og(t),o=i?n.residualClasses:n.residualStyles;if(r===null)(i?n.classBindings:n.styleBindings)===0&&(e=$u(null,t,n,e,i),e=Wo(e,n.attrs,i),o=null);else{let a=n.directiveStylingLast;if(a===-1||t[a]!==r)if(e=$u(r,t,n,e,i),o===null){let c=mN(t,n,i);c!==void 0&&Array.isArray(c)&&(c=$u(null,t,n,c[1],i),c=Wo(c,n.attrs,i),pN(t,n,i,c))}else o=fN(t,n,i)}return o!==void 0&&(i?n.residualClasses=o:n.residualStyles=o),e}function mN(t,n,e){let i=e?n.classBindings:n.styleBindings;if(Ar(i)!==0)return t[Vi(i)]}function pN(t,n,e,i){let r=e?n.classBindings:n.styleBindings;t[Vi(r)]=i}function fN(t,n,e){let i,r=n.directiveEnd;for(let o=1+n.directiveStylingLast;o<r;o++){let a=t[o].hostAttrs;i=Wo(i,a,e)}return Wo(i,n.attrs,e)}function $u(t,n,e,i,r){let o=null,a=e.directiveEnd,s=e.directiveStylingLast;for(s===-1?s=e.directiveStart:s++;s<a&&(o=n[s],i=Wo(i,o.hostAttrs,r),o!==t);)s++;return t!==null&&(e.directiveStylingLast=s),i}function Wo(t,n,e){let i=e?1:2,r=-1;if(n!==null)for(let o=0;o<n.length;o++){let a=n[o];typeof a=="number"?r=a:r===i&&(Array.isArray(t)||(t=t===void 0?[]:["",t]),Vs(t,a,e?!0:n[++o]))}return t===void 0?null:t}function hN(t,n,e){if(e==null||e==="")return it;let i=[],r=jt(e);if(Array.isArray(r))for(let o=0;o<r.length;o++)t(i,r[o],!0);else if(r instanceof Set)for(let o of r)t(i,o,!0);else if(typeof r=="object")for(let o in r)Object.hasOwn(r,o)&&t(i,o,r[o]);else typeof r=="string"&&n(i,r);return i}function gN(t,n,e){let i=String(n);i!==""&&!i.includes(" ")&&Vs(t,i,e)}function vN(t,n,e,i,r,o,a,s){r===Nt&&(r=it);let c=0,l=0,d=0<r.length?r[0]:null,u=0<o.length?o[0]:null;for(;d!==null||u!==null;){let f=c<r.length?r[c+1]:void 0,p=l<o.length?o[l+1]:void 0,h=null,y;d===u?(c+=2,l+=2,f!==p&&(h=u,y=p)):u===null||d!==null&&d<u?(c+=2,h=d):(l+=2,h=u,y=p),h!==null&&A_(t,n,e,i,h,y,a,s),d=c<r.length?r[c]:null,u=l<o.length?o[l]:null}}function A_(t,n,e,i,r,o,a,s){if(!(n.type&3))return;let c=t.data,l=c[s+1],d=eN(l)?Bv(c,n,e,r,Ar(l),a):void 0;if(!Dc(d)){Dc(o)||QM(l)&&(o=Bv(c,null,e,r,s,a));let u=fu(dn(),e);x0(i,a,u,r,o)}}function Bv(t,n,e,i,r,o){let a=n===null,s;for(;r>0;){let c=t[r],l=Array.isArray(c),d=l?c[1]:c,u=d===null,f=e[r+1];f===Nt&&(f=u?it:void 0);let p=u?js(f,i):d===i?f:void 0;if(l&&!Dc(p)&&(p=js(c,i)),Dc(p)&&(s=p,a))return s;let h=t[r+1];r=a?Vi(h):Ar(h)}if(n!==null){let c=o?n.residualClasses:n.residualStyles;c!=null&&(s=js(c,i))}return s}function Dc(t){return t!==void 0}function yN(t,n){return t==null||t===""||(typeof n=="string"?t=jt(t)+n:typeof t=="object"&&(t=ks(jt(t)))),t}function k_(t,n){return(t.flags&(n?8:16))!==0}function z(t,n=""){let e=V(),i=Te(),r=t+ue,o=i.firstCreatePass?Fr(i,r,1,n,null):i.data[r],a=R_(i,e,o,n);e[r]=a,tc()&&dp(i,e,a,o),_r(o,!1)}var R_=(t,n,e,i)=>(Dn(!0),Zy(n[ce],i));function bN(t,n,e,i){let r=!Tc(n,e);if(Dn(r),r)return Zy(n[ce],i);let o=n[ot],a=jc(o,t,n,e);if(a==null)throw new _(-512,!1);return a}function O_(){R_=bN}function _N(t,n,e,i=""){return pn(t,Ai(),e)?n+ur(e)+i:Nt}function wN(t,n,e,i,r,o=""){let a=Ng(),s=yI(t,a,e,r);return qs(2),s?n+ur(e)+i+ur(r)+o:Nt}function ut(t){return gn("",t),ut}function gn(t,n,e){let i=V(),r=_N(i,t,n,e);return r!==Nt&&F_(i,dn(),r),gn}function Xc(t,n,e,i,r){let o=V(),a=wN(o,t,n,e,i,r);return a!==Nt&&F_(o,dn(),a),Xc}function F_(t,n,e){let i=fu(n,t);zD(t[ce],i,e)}function Hv(t,n,e){let i=Te();i.firstCreatePass&&P_(n,i.data,i.blueprint,Sn(t),e)}function P_(t,n,e,i,r){if(t=tt(t),Array.isArray(t))for(let o=0;o<t.length;o++)P_(t[o],n,e,i,r);else{let o=Te(),a=V(),s=Ge(),c=xi(t)?t:tt(t.provide),l=lu(t),d=s.providerIndexes&1048575,u=s.directiveStart,f=s.providerIndexes>>20;if(xi(t)||!t.multi){let p=new Pi(l,r,We,null),h=Wu(c,n,r?d:d+f,u);h===-1?(Ku(vc(s,a),o,c),Gu(o,t,n.length),n.push(c),s.directiveStart++,s.directiveEnd++,r&&(s.providerIndexes+=1048576),e.push(p),a.push(p)):(e[h]=p,a[h]=p)}else{let p=Wu(c,n,d+f,u),h=Wu(c,n,d,d+f),y=p>=0&&e[p],b=h>=0&&e[h];if(r&&!b||!r&&!y){Ku(vc(s,a),o,c);let N=EN(r?xN:CN,e.length,r,i,l,t);!r&&b&&(e[h].providerFactory=N),Gu(o,t,n.length,0),n.push(c),s.directiveStart++,s.directiveEnd++,r&&(s.providerIndexes+=1048576),e.push(N),a.push(N)}else{let N=L_(e[r?h:p],l,!r&&i);Gu(o,t,p>-1?p:h,N)}!r&&i&&b&&e[h].componentProviders++}}}function Gu(t,n,e,i){let r=xi(n),o=pg(n);if(r||o){let c=(o?tt(n.useClass):n).prototype.ngOnDestroy;if(c){let l=t.destroyHooks||(t.destroyHooks=[]);if(!r&&n.multi){let d=l.indexOf(e);d===-1?l.push(e,[i,c]):l[d+1].push(i,c)}else l.push(e,c)}}}function L_(t,n,e){return e&&t.componentProviders++,t.multi.push(n)-1}function Wu(t,n,e,i){for(let r=e;r<i;r++)if(n[r]===t)return r;return-1}function CN(t,n,e,i,r){return km(this.multi,[])}function xN(t,n,e,i,r){let o=this.multi,a;if(this.providerFactory){let s=this.providerFactory.componentProviders,c=Vo(i,i[M],this.providerFactory.index,r);a=c.slice(0,s),km(o,a);for(let l=s;l<c.length;l++)a.push(c[l])}else a=[],km(o,a);return a}function km(t,n){for(let e=0;e<t.length;e++){let i=t[e];n.push(i())}return n}function EN(t,n,e,i,r,o){let a=new Pi(t,e,We,null);return a.multi=[],a.index=n,a.componentProviders=0,L_(a,r,i&&!e),a}function Qe(t,n){return e=>{e.providersResolver=(i,r)=>Hv(i,r?r(t):t,!1),n&&(e.viewProvidersResolver=(i,r)=>Hv(i,r?r(n):n,!0))}}var SN=()=>null,DN=()=>{};var Fp=new g("");function V_(){return SN()}function j_(t){t.requested&&t.activated&&DN(t.injector,t.document)}function Pp(t,n){return Vc(t,n)}var B_=(()=>{class t{applicationErrorHandler=m(In);appRef=m(qe);taskService=m(Kn);ngZone=m(k);zonelessEnabled=m(Fo);tracing=m(fn,{optional:!0});zoneIsDefined=typeof Zone<"u"&&!!Zone.root.run;schedulerTickApplyArgs=[{data:{__scheduler_tick__:!0}}];subscriptions=new ge;innerNgZone=this.zoneIsDefined?this.ngZone._inner??null:null;scheduleInRootZone=!this.zonelessEnabled&&this.zoneIsDefined&&(m(Ru,{optional:!0})??!1);cancelScheduledCallback=null;useMicrotaskScheduler=!1;runningTick=!1;pendingRenderTaskId=null;constructor(){this.subscriptions.add(this.appRef.afterTick.subscribe(()=>{let e=this.taskService.add();if(!this.runningTick&&(this.cleanup(),!this.zonelessEnabled||this.appRef.includeAllTestViews)){this.taskService.remove(e);return}this.switchToMicrotaskScheduler(),this.taskService.remove(e)})),this.subscriptions.add(this.ngZone.onUnstable.subscribe(()=>{this.runningTick||this.cleanup()}))}switchToMicrotaskScheduler(){this.ngZone.runOutsideAngular(()=>{let e=this.taskService.add();this.useMicrotaskScheduler=!0,queueMicrotask(()=>{this.useMicrotaskScheduler=!1,this.taskService.remove(e)})})}notify(e){if(!this.zonelessEnabled&&e===5)return;switch(e){case 0:case 2:{this.appRef.dirtyFlags|=2;break}case 3:case 4:case 5:case 1:{this.appRef.dirtyFlags|=4;break}case 6:{this.appRef.dirtyFlags|=2;break}case 12:{this.appRef.dirtyFlags|=16;break}case 13:{this.appRef.dirtyFlags|=2;break}case 11:break;default:this.appRef.dirtyFlags|=8}if(this.appRef.tracingSnapshot=this.tracing?.snapshot(this.appRef.tracingSnapshot)??null,!this.shouldScheduleTick())return;let i=this.useMicrotaskScheduler?Ug:Nu;this.pendingRenderTaskId=this.taskService.add(),this.scheduleInRootZone?this.cancelScheduledCallback=Zone.root.run(()=>i(()=>this.tick())):this.cancelScheduledCallback=this.ngZone.runOutsideAngular(()=>i(()=>this.tick()))}shouldScheduleTick(){return!(this.appRef.destroyed||this.pendingRenderTaskId!==null||this.runningTick||this.appRef._runningTick||!this.zonelessEnabled&&this.innerNgZone!==null&&this.isInNgZone())}isInNgZone(){let e=Zone.current;for(;e;){if(e===this.innerNgZone)return!0;e=e.parent}return!1}tick(){if(this.runningTick||this.appRef.destroyed)return;if(this.appRef.dirtyFlags===0){this.cleanup();return}!this.zonelessEnabled&&this.appRef.dirtyFlags&7&&(this.appRef.dirtyFlags|=1);let e=this.taskService.add();try{this.ngZone.run(()=>{this.runningTick=!0,this.appRef._tick()},void 0,this.schedulerTickApplyArgs)}catch(i){this.applicationErrorHandler(i)}finally{this.taskService.remove(e),this.cleanup()}}ngOnDestroy(){this.subscriptions.unsubscribe(),this.cleanup()}cleanup(){if(this.runningTick=!1,this.cancelScheduledCallback?.(),this.cancelScheduledCallback=null,this.pendingRenderTaskId!==null){let e=this.pendingRenderTaskId;this.pendingRenderTaskId=null,this.taskService.remove(e)}}static \u0275fac=function(i){return new(i||t)};static \u0275prov=R({token:t,factory:t.\u0275fac})}return t})();function H_(){return[{provide:Kt,useExisting:B_},{provide:k,useClass:Co},{provide:Fo,useValue:!0}]}var Qc=class{destroyed=!1;listeners=null;errorHandler=m(rt,{optional:!0});isEmitting=!1;hasNullListeners=!1;destroyRef=m(Ne);constructor(){this.destroyRef.onDestroy(()=>{this.destroyed=!0,this.listeners=null})}subscribe(n){if(this.destroyed)throw new _(953,!1);return(this.listeners??=[]).push(n),{unsubscribe:()=>{let e=this.listeners?this.listeners.indexOf(n):-1;e>-1&&(this.isEmitting?(this.hasNullListeners=!0,this.listeners[e]=null):this.listeners.splice(e,1))}}}emit(n){if(this.destroyed){console.warn(Zt(953,!1));return}if(this.listeners===null)return;this.isEmitting=!0;let e=I(null);try{for(let i of this.listeners)try{i!==null&&i(n)}catch(r){this.errorHandler?.handleError(r)}}finally{this.hasNullListeners&&(this.hasNullListeners=!1,this.listeners&&IN(this.listeners)),I(e),this.isEmitting=!1}}};function IN(t){let n=t.length-1;for(;n>-1;)t[n]===null&&t.splice(n,1),n--}var Jc=new g("");function Je(t,n){return ao(t,n?.equal)}function Ce(t){return xh(t)}var Hp={JSACTION:"__jsaction",OWNER:"__owner"},G_=Object.create(null);function MN(t){return t[Hp.JSACTION]}function z_(t,n){t[Hp.JSACTION]=n}function NN(t){return G_[t]}function TN(t,n){G_[t]=n}var O={CLICK:"click",CLICKMOD:"clickmod",DBLCLICK:"dblclick",FOCUS:"focus",FOCUSIN:"focusin",BLUR:"blur",FOCUSOUT:"focusout",SUBMIT:"submit",KEYDOWN:"keydown",KEYPRESS:"keypress",KEYUP:"keyup",MOUSEOVER:"mouseover",MOUSEOUT:"mouseout",MOUSEENTER:"mouseenter",MOUSELEAVE:"mouseleave",POINTEROVER:"pointerover",POINTEROUT:"pointerout",POINTERENTER:"pointerenter",POINTERLEAVE:"pointerleave",ERROR:"error",LOAD:"load",TOUCHSTART:"touchstart",TOUCHEND:"touchend",TOUCHMOVE:"touchmove",TOGGLE:"toggle"},AN=[O.MOUSEENTER,O.MOUSELEAVE,"pointerenter","pointerleave"],ZB=[O.CLICK,O.DBLCLICK,O.FOCUSIN,O.FOCUSOUT,O.KEYDOWN,O.KEYUP,O.KEYPRESS,O.MOUSEOVER,O.MOUSEOUT,O.SUBMIT,O.TOUCHSTART,O.TOUCHEND,O.TOUCHMOVE,"touchcancel","auxclick","change","compositionstart","compositionupdate","compositionend","beforeinput","input","select","copy","cut","paste","mousedown","mouseup","wheel","contextmenu","dragover","dragenter","dragleave","drop","dragstart","dragend","pointerdown","pointermove","pointerup","pointercancel","pointerover","pointerout","gotpointercapture","lostpointercapture","ended","loadedmetadata","pagehide","pageshow","visibilitychange","beforematch"],kN=[O.FOCUS,O.BLUR,O.ERROR,O.LOAD,O.TOGGLE],zp=t=>kN.indexOf(t)>=0;function RN(t){return t===O.MOUSEENTER?O.MOUSEOVER:t===O.MOUSELEAVE?O.MOUSEOUT:t===O.POINTERENTER?O.POINTEROVER:t===O.POINTERLEAVE?O.POINTEROUT:t}function ON(t,n,e,i){let r=!1;zp(n)&&(r=!0);let o=typeof i=="boolean"?{capture:r,passive:i}:r;return t.addEventListener(n,e,o),{eventType:n,handler:e,capture:r,passive:i}}function FN(t,n){if(t.removeEventListener){let e=typeof n.passive=="boolean"?{capture:n.capture}:n.capture;t.removeEventListener(n.eventType,n.handler,e)}else t.detachEvent&&t.detachEvent(`on${n.eventType}`,n.handler)}function PN(t){t.preventDefault?t.preventDefault():t.returnValue=!1}var U_=typeof navigator<"u"&&/Macintosh/.test(navigator.userAgent);function LN(t){return t.which===2||t.which==null&&t.button===4}function VN(t){return U_&&t.metaKey||!U_&&t.ctrlKey||LN(t)||t.shiftKey}function jN(t,n,e){let i=t.relatedTarget;return(t.type===O.MOUSEOVER&&n===O.MOUSEENTER||t.type===O.MOUSEOUT&&n===O.MOUSELEAVE||t.type===O.POINTEROVER&&n===O.POINTERENTER||t.type===O.POINTEROUT&&n===O.POINTERLEAVE)&&(!i||i!==e&&!e.contains(i))}function BN(t,n){let e={};for(let i in t){if(i==="srcElement"||i==="target")continue;let r=i,o=t[r];typeof o!="function"&&(e[r]=o)}return t.type===O.MOUSEOVER?e.type=O.MOUSEENTER:t.type===O.MOUSEOUT?e.type=O.MOUSELEAVE:t.type===O.POINTEROVER?e.type=O.POINTERENTER:e.type=O.POINTERLEAVE,e.target=e.srcElement=n,e.bubbles=!1,e._originalEvent=t,e}var il=class{element;handlerInfos=[];constructor(n){this.element=n}addEventListener(n,e,i){this.handlerInfos.push(ON(this.element,n,e(this.element),i))}cleanUp(){for(let n=0;n<this.handlerInfos.length;n++)FN(this.element,this.handlerInfos[n]);this.handlerInfos=[]}},HN={EVENT_ACTION_SEPARATOR:":"};function ii(t){return t.eventType}function Up(t,n){t.eventType=n}function tl(t){return t.event}function W_(t,n){t.event=n}function q_(t){return t.targetElement}function Y_(t,n){t.targetElement=n}function K_(t){return t.eic}function zN(t,n){t.eic=n}function UN(t){return t.timeStamp}function $N(t,n){t.timeStamp=n}function nl(t){return t.eia}function Z_(t,n,e){t.eia=[n,e]}function Lp(t){t.eia=void 0}function el(t){return t[1]}function GN(t){return t.eirp}function X_(t,n){t.eirp=n}function Q_(t){return t.eir}function J_(t,n){t.eir=n}function ew(t){return{eventType:t.eventType,event:t.event,targetElement:t.targetElement,eic:t.eic,eia:t.eia,timeStamp:t.timeStamp,eirp:t.eirp,eiack:t.eiack,eir:t.eir}}function WN(t,n,e,i,r,o,a,s){return{eventType:t,event:n,targetElement:e,eic:i,timeStamp:r,eia:o,eirp:a,eiack:s}}var Vp=class t{eventInfo;constructor(n){this.eventInfo=n}getEventType(){return ii(this.eventInfo)}setEventType(n){Up(this.eventInfo,n)}getEvent(){return tl(this.eventInfo)}setEvent(n){W_(this.eventInfo,n)}getTargetElement(){return q_(this.eventInfo)}setTargetElement(n){Y_(this.eventInfo,n)}getContainer(){return K_(this.eventInfo)}setContainer(n){zN(this.eventInfo,n)}getTimestamp(){return UN(this.eventInfo)}setTimestamp(n){$N(this.eventInfo,n)}getAction(){let n=nl(this.eventInfo);if(n)return{name:n[0],element:n[1]}}setAction(n){if(!n){Lp(this.eventInfo);return}Z_(this.eventInfo,n.name,n.element)}getIsReplay(){return GN(this.eventInfo)}setIsReplay(n){X_(this.eventInfo,n)}getResolved(){return Q_(this.eventInfo)}setResolved(n){J_(this.eventInfo,n)}clone(){return new t(ew(this.eventInfo))}},qN=Object.create(null),YN=/\s*;\s*/,KN=O.CLICK,jp=class{a11yClickSupport=!1;clickModSupport=!0;syntheticMouseEventSupport;updateEventInfoForA11yClick=void 0;preventDefaultForA11yClick=void 0;populateClickOnlyAction=void 0;constructor({syntheticMouseEventSupport:n=!1,clickModSupport:e=!0}={}){this.syntheticMouseEventSupport=n,this.clickModSupport=e}resolveEventType(n){this.clickModSupport&&ii(n)===O.CLICK&&VN(tl(n))?Up(n,O.CLICKMOD):this.a11yClickSupport&&this.updateEventInfoForA11yClick(n)}resolveAction(n){Q_(n)||(this.populateAction(n,q_(n)),J_(n,!0))}resolveParentAction(n){let e=nl(n),i=e&&el(e);Lp(n);let r=i&&this.getParentNode(i);r&&this.populateAction(n,r)}populateAction(n,e){let i=e;for(;i&&i!==K_(n)&&(i.nodeType===Node.ELEMENT_NODE&&this.populateActionOnElement(i,n),!nl(n));)i=this.getParentNode(i);let r=nl(n);if(r&&(this.a11yClickSupport&&this.preventDefaultForA11yClick(n),this.syntheticMouseEventSupport&&(ii(n)===O.MOUSEENTER||ii(n)===O.MOUSELEAVE||ii(n)===O.POINTERENTER||ii(n)===O.POINTERLEAVE)))if(jN(tl(n),ii(n),el(r))){let o=BN(tl(n),el(r));W_(n,o),Y_(n,el(r))}else Lp(n)}getParentNode(n){let e=n[Hp.OWNER];if(e)return e;let i=n.parentNode;return i?.nodeName==="#document-fragment"?i?.host??null:i}populateActionOnElement(n,e){let i=this.parseActions(n),r=i[ii(e)];r!==void 0&&Z_(e,r,n),this.a11yClickSupport&&this.populateClickOnlyAction(n,e,i)}parseActions(n){let e=MN(n);if(!e){let i=n.getAttribute(xr.JSACTION);if(!i)e=qN,z_(n,e);else{if(e=NN(i),!e){e=Object.create(null);let r=i.split(YN);for(let o=0;o<r.length;o++){let a=r[o];if(!a)continue;let s=a.indexOf(HN.EVENT_ACTION_SEPARATOR),c=s!==-1,l=c?a.substr(0,s).trim():KN,d=c?a.substr(s+1).trim():a;e[l]=d}TN(i,e)}z_(n,e)}}return e}addA11yClickSupport(n,e,i){this.a11yClickSupport=!0,this.updateEventInfoForA11yClick=n,this.preventDefaultForA11yClick=e,this.populateClickOnlyAction=i}},tw=(function(t){return t[t.I_AM_THE_JSACTION_FRAMEWORK=0]="I_AM_THE_JSACTION_FRAMEWORK",t})(tw||{}),Bp=class{dispatchDelegate;actionResolver;eventReplayer;eventReplayScheduled=!1;replayEventInfoWrappers=[];constructor(n,{actionResolver:e,eventReplayer:i}={}){this.dispatchDelegate=n,this.actionResolver=e,this.eventReplayer=i}dispatch(n){let e=new Vp(n);this.actionResolver?.resolveEventType(n),this.actionResolver?.resolveAction(n);let i=e.getAction();if(i&&ZN(i.element,e)&&PN(e.getEvent()),this.eventReplayer&&e.getIsReplay()){this.scheduleEventInfoWrapperReplay(e);return}this.dispatchDelegate(e)}scheduleEventInfoWrapperReplay(n){this.replayEventInfoWrappers.push(n),!this.eventReplayScheduled&&(this.eventReplayScheduled=!0,Promise.resolve().then(()=>{this.eventReplayScheduled=!1,this.eventReplayer(this.replayEventInfoWrappers)}))}};function ZN(t,n){return t.tagName==="A"&&(n.getEventType()===O.CLICK||n.getEventType()===O.CLICKMOD)}var nw=Symbol.for("propagationStopped"),$p={REPLAY:101};var XN="`preventDefault` called during event replay.";var QN="`composedPath` called during event replay.",rl=class{dispatchDelegate;clickModSupport;actionResolver;dispatcher;constructor(n,e=!0){this.dispatchDelegate=n,this.clickModSupport=e,this.actionResolver=new jp({clickModSupport:e}),this.dispatcher=new Bp(i=>{this.dispatchToDelegate(i)},{actionResolver:this.actionResolver})}dispatch(n){this.dispatcher.dispatch(n)}dispatchToDelegate(n){for(n.getIsReplay()&&tT(n),JN(n);n.getAction();){if(nT(n),zp(n.getEventType())&&n.getAction().element!==n.getTargetElement()||(this.dispatchDelegate(n.getEvent(),n.getAction().name),eT(n)))return;this.actionResolver.resolveParentAction(n.eventInfo)}}};function JN(t){let n=t.getEvent(),e=t.getEvent().stopPropagation.bind(n),i=()=>{n[nw]=!0,e()};Ui(n,"stopPropagation",i),Ui(n,"stopImmediatePropagation",i)}function eT(t){return!!t.getEvent()[nw]}function tT(t){let n=t.getEvent(),e=t.getTargetElement(),i=n.preventDefault.bind(n);Ui(n,"target",e),Ui(n,"eventPhase",$p.REPLAY),Ui(n,"preventDefault",()=>{throw i(),new Error(XN+"")}),Ui(n,"composedPath",()=>{throw new Error(QN+"")})}function nT(t){let n=t.getEvent(),e=t.getAction()?.element;e&&Ui(n,"currentTarget",e,{configurable:!0})}function Ui(t,n,e,{configurable:i=!1}={}){Object.defineProperty(t,n,{value:e,configurable:i})}function iw(t,n){t.ecrd(e=>{n.dispatch(e)},tw.I_AM_THE_JSACTION_FRAMEWORK)}function iT(t){return t?.q??[]}function rw(t){t&&($_(t.c,t.et,t.h),$_(t.c,t.etc,t.h,!0))}function $_(t,n,e,i){for(let r=0;r<n.length;r++)t.removeEventListener(n[r],e,i)}var rT=!1,ow=(()=>{class t{static MOUSE_SPECIAL_SUPPORT=rT;containerManager;eventHandlers={};browserEventTypeToExtraEventTypes={};dispatcher=null;queuedEventInfos=[];constructor(e){this.containerManager=e}handleEvent(e,i,r){let o=WN(e,i,i.target,r,Date.now());this.handleEventInfo(o)}handleEventInfo(e){if(!this.dispatcher){X_(e,!0),this.queuedEventInfos?.push(e);return}this.dispatcher(e)}addEvent(e,i,r){if(e in this.eventHandlers||!this.containerManager||!t.MOUSE_SPECIAL_SUPPORT&&AN.indexOf(e)>=0)return;let o=(s,c,l)=>{this.handleEvent(s,c,l)};this.eventHandlers[e]=o;let a=RN(i||e);if(a!==e){let s=this.browserEventTypeToExtraEventTypes[a]||[];s.push(e),this.browserEventTypeToExtraEventTypes[a]=s}this.containerManager.addEventListener(a,s=>c=>{o(e,c,s)},r)}replayEarlyEvents(e=window._ejsa){e&&(this.replayEarlyEventInfos(e.q),rw(e),delete window._ejsa)}replayEarlyEventInfos(e){for(let i=0;i<e.length;i++){let r=e[i],o=this.getEventTypesForBrowserEventType(r.eventType);for(let a=0;a<o.length;a++){let s=ew(r);Up(s,o[a]),this.handleEventInfo(s)}}}getEventTypesForBrowserEventType(e){let i=[];return this.eventHandlers[e]&&i.push(e),this.browserEventTypeToExtraEventTypes[e]&&i.push(...this.browserEventTypeToExtraEventTypes[e]),i}handler(e){return this.eventHandlers[e]}cleanUp(){this.containerManager?.cleanUp(),this.containerManager=null,this.eventHandlers={},this.browserEventTypeToExtraEventTypes={},this.dispatcher=null,this.queuedEventInfos=[]}registerDispatcher(e,i){this.ecrd(e,i)}ecrd(e,i){if(this.dispatcher=e,this.queuedEventInfos?.length){for(let r=0;r<this.queuedEventInfos.length;r++)this.handleEventInfo(this.queuedEventInfos[r]);this.queuedEventInfos=null}}}return t})();function aw(t,n=window){return iT(n._ejsas?.[t])}function Gp(t,n=window){n._ejsas&&(rw(n._ejsas[t]),n._ejsas[t]=void 0)}function hw(t,n){let e=Object.create(Uv);e.value=t,e.transformFn=n?.transform;function i(){if(jn(e),e.value===Rm){let r=null;throw new _(-950,r)}return e.value}return i[ze]=e,i}var cl=class{attributeName;constructor(n){this.attributeName=n}__NG_ELEMENT_ID__=()=>Fm(this.attributeName);toString(){return`HostAttributeToken ${this.attributeName}`}},gw=(()=>{let t=new g("");return t.__NG_ELEMENT_ID__=n=>{let e=Ge();if(e===null)throw new _(-204,!1);if(e.type&2)return e.value;if(n&8)return null;throw new _(-204,!1)},t})();function vw(t){return new Qc}function sw(t,n){return hw(t,n)}function MT(t){return hw(Rm,t)}var na=(sw.required=MT,sw);function cw(t,n){return Dp(n)}function NT(t,n){return Ip(n)}var ia=(cw.required=NT,cw);function lw(t,n){return Dp(n)}function TT(t,n){return Ip(n)}var yw=(lw.required=TT,lw);var ol=new WeakSet,dw="";function uw(t){return t.get(Um,Ey)}function bw(){let t=[{provide:Um,useFactory:()=>{let n=!0;{let e=m(lt);n=!!window._ejsas?.[e]}return n&&rn("NgEventReplay"),n}}];return t.push({provide:xn,useValue:()=>{let n=m(qe),{injector:e}=n;if(!ol.has(n)){let i=m(Gm);if(uw(e)){ky();let r=e.get(lt),o=Ty(r,(a,s,c)=>{a.nodeType!==Node.ELEMENT_NODE||!a.hasAttribute(xr.JSACTION)||(Dy(a,s,c),Iy(a,i))});n.onDestroy(o)}}},multi:!0},{provide:kn,useFactory:()=>{let n=m(qe),{injector:e}=n;return()=>{if(!uw(e)||ol.has(n))return;ol.add(n);let i=e.get(lt);n.onDestroy(()=>{ol.delete(n),Gp(i)}),n.whenStable().then(()=>{if(n.destroyed)return;let r=e.get(Ny);if(!AT(r,e))return;let o=e.get(Gm);o.get(dw)?.forEach(My),o.delete(dw);let a=r.instance;Vy(e)?n.onDestroy(()=>a.cleanUp()):a.cleanUp()})}},multi:!0}),t}var AT=(t,n)=>{let e=n.get(lt),i=window._ejsas?.[e];if(!i)return console.warn(Zt(511,!1)),!1;let r=t.instance=new ow(new il(i.c));for(let s of i.et)r.addEvent(s);for(let s of i.etc)r.addEvent(s);let o=aw(e);r.replayEarlyEventInfos(o),Gp(e);let a=new rl(s=>{kT(n,s,s.currentTarget)});return iw(r,a),!0};function kT(t,n,e){let i=(e&&e.getAttribute(Ko))??"";/d\d+/.test(i)?RT(i,t,n,e):n.eventPhase===$p.REPLAY&&Wm(n,e)}function RT(t,n,e,i){let r=n.get(Sy);r.push({event:e,currentTarget:i}),E_(n,t,OT(r))}function OT(t){return n=>{let e=new Set(n),i=[];for(let{event:r,currentTarget:o}of t){let a=o.getAttribute(Ko);e.has(a)?Wm(r,o):i.push({event:r,currentTarget:o})}t.length=0,t.push(...i)}}var mw=!1;var FT=1e4;function PT(){mw||(mw=!0,Py(),S_(),O_(),D_(),b_(),r_(),Hb(),vb())}function LT(t){return t.whenStable()}function _w(){let t=[{provide:Yo,useFactory:()=>{let n=!0;return n=!!m(Xn,{optional:!0})?.get(qm,null),n&&rn("NgHydration"),n}},{provide:xn,useValue:()=>{Lb(!1);let n=m(D);m(Yo)&&(Hy(n),PT())},multi:!0}];return t.push({provide:zm,useFactory:()=>m(Yo)},{provide:kn,useFactory:()=>{let n=m(Kt);if(m(Yo)){let e=m(qe);return()=>{LT(e).then(()=>{e.destroyed||(wp(e),n.notify(7))})}}return()=>{}},multi:!0}),sn(t)}function ww(){let t=[bw(),{provide:$m,useValue:!0},{provide:Zo,useFactory:V_}];return t.push({provide:Fp,useFactory:()=>({requested:!1,activated:!1,injector:m(B),document:m(D)})},{provide:kn,useFactory:()=>{let n=m(Fp);return()=>{n.requested||(n.requested=!0,j_(n))}},multi:!0}),t}var y$=FT-1e3;var yt=(()=>{class t{static __NG_ELEMENT_ID__=VT}return t})();function VT(t){return jT(Ge(),V(),(t&16)===16)}function jT(t,n,e){if(ln(t)&&!e){let i=Pt(t.index,n);return new Qn(i,i)}else if(t.type&175){let i=n[Be];return new Qn(i,n)}return null}var qp=new g(""),BT=new g("");function al(t){return!t.moduleRef}function HT(t){let n=al(t)?t.r3Injector:t.moduleRef.injector,e=n.get(k);return e.run(()=>{al(t)?t.r3Injector.resolveInjectorInitializers():t.moduleRef.resolveInjectorInitializers();let i=n.get(In),r;if(e.runOutsideAngular(()=>{r=e.onError.subscribe({next:i})}),al(t)){let a=()=>n.destroy(),s=t.platformInjector.get(qp);s.add(a),n.onDestroy(()=>{r.unsubscribe(),s.delete(a)})}else{let a=()=>t.moduleRef.destroy(),s=t.platformInjector.get(qp);s.add(a),t.moduleRef.onDestroy(()=>{Lo(t.allPlatformModules,t.moduleRef),r.unsubscribe(),s.delete(a)})}let o=(a,s)=>{if(!n.destroyed){if(!n.get(BT,!0)){s?.();return}a()}};return UT(i,e,n,()=>{let a=n.get(Kn),s=a.add(),c=n.get(Tp);if(al(t)){let l=n.get(qe);return c.runInitializers(),c.donePromise.then(()=>(o(()=>{t.rootComponent!==void 0&&l.bootstrap(t.rootComponent)}),l)).finally(()=>{a.remove(s)})}return c.runInitializers(),c.donePromise.then(()=>(o(()=>zT?.(t.moduleRef,t.allPlatformModules),()=>t.allPlatformModules.push(t.moduleRef)),t.moduleRef)).finally(()=>{a.remove(s)})})})}var zT;function UT(t,n,e,i){try{let r=i();return Hi(r)?r.catch(o=>{throw e.destroyed||n.runOutsideAngular(()=>t(o)),o}):r}catch(r){throw e.destroyed||n.runOutsideAngular(()=>t(r)),r}}var sl=null;function $T(t=[],n){return B.create({name:n,providers:[{provide:Mo,useValue:"platform"},{provide:qp,useValue:new Set([()=>sl=null])},...t]})}function GT(t=[]){if(sl)return sl;let n=$T(t);return sl=n,C_(),WT(n),n}function WT(t){let n=t.get(nc,null);hr(t,()=>{n?.forEach(e=>e())})}function Cw(t){let{rootComponent:n,appProviders:e,platformProviders:i,platformRef:r}=t;se(ne.BootstrapApplicationStart);try{let o=r?.injector??GT(i),a=[H_(),Yg,...e||[]],s=new $o({providers:a,parent:o,debugName:"",runEnvironmentInitializers:!1});if(r?.destroyed){let c=s.injector.get(qe);return s.injector.destroy(),Promise.resolve(c)}return HT({r3Injector:s.injector,platformInjector:o,rootComponent:n})}catch(o){return Promise.reject(o)}finally{se(ne.BootstrapApplicationEnd)}}function he(t){return typeof t=="boolean"?t:t!=null&&t!=="false"}function ra(t,n=NaN){return!isNaN(parseFloat(t))&&!isNaN(Number(t))?Number(t):n}var Wp=Symbol("NOT_SET"),xw=new Set,qT=te(E({},Ji),{kind:"afterRenderEffectPhase",consumerIsAlwaysLive:!0,consumerAllowSignalWrites:!0,value:Wp,cleanup:null,consumerMarkedDirty(){if(this.sequence.impl.executing){if(this.sequence.lastPhase===null||this.sequence.lastPhase<this.phase)return;this.sequence.erroredOrDestroyed=!0}this.sequence.scheduler.notify(7)},phaseFn(t){if(this.sequence.lastPhase=this.phase,!this.dirty)return this.signal;if(this.dirty=!1,this.value!==Wp&&!Xi(this))return this.signal;try{for(let r of this.cleanup??xw)r()}finally{this.cleanup?.clear()}let n=[];t!==void 0&&n.push(t),n.push(this.registerCleanupFn);let e=Bn(this),i;try{i=this.userFn.apply(null,n)}finally{ui(this,e)}return(this.value===Wp||!this.equal(this.value,i))&&(this.value=i,this.version++),this.signal}}),Yp=class extends Bo{scheduler;lastPhase=null;nodes=[void 0,void 0,void 0,void 0];onDestroyFns=null;constructor(n,e,i,r,o,a=null,s){super(n,[void 0,void 0,void 0,void 0],i,!1,o.get(Ne),a),this.scheduler=r;for(let c of sp){let l=e[c];if(l===void 0)continue;let d=Object.create(qT);d.sequence=this,d.phase=c,d.userFn=l,d.dirty=!0,d.signal=()=>(jn(d),d.value),d.signal[ze]=d,d.registerCleanupFn=u=>(d.cleanup??=new Set).add(u),this.nodes[c]=d,this.hooks[c]=u=>d.phaseFn(u)}}afterRun(){super.afterRun(),this.lastPhase=null}destroy(){if(this.onDestroyFns!==null)for(let n of this.onDestroyFns)n();super.destroy();for(let n of this.nodes)if(n)try{for(let e of n.cleanup??xw)e()}finally{Hn(n)}}};function Kp(t,n){let e=n?.injector??m(B),i=e.get(Kt),r=e.get(Rc),o=e.get(fn,null,{optional:!0});r.impl??=e.get(cp);let a=t;typeof a=="function"&&(a={mixedReadWrite:t});let s=e.get(wr,null,{optional:!0}),c=new Yp(r.impl,[a.earlyRead,a.write,a.mixedReadWrite,a.read],s?.view,i,e,o?.snapshot(null),void 0);return r.impl.register(c),c}function ll(t,n){let e=Cn(t),i=n.elementInjector||fr(),o=new Tr(e).create(i,n.projectableNodes,n.hostElement,n.environmentInjector,n.directives,n.bindings);return n.onError&&(o.hostView._lView[yr]=n.onError),o}var Ew=null;function $t(){return Ew}function Zp(t){Ew??=t}var oa=class{},Lr=(()=>{class t{historyGo(e){throw new Error("")}static \u0275fac=function(i){return new(i||t)};static \u0275prov=Z({token:t,factory:()=>m(Sw),providedIn:"platform"})}return t})();var Sw=(()=>{class t extends Lr{_location;_history;_doc=m(D);constructor(){super(),this._location=window.location,this._history=window.history}getBaseHrefFromDOM(){return $t().getBaseHref(this._doc)}onPopState(e){let i=$t().getGlobalEventTarget(this._doc,"window");return i.addEventListener("popstate",e,!1),()=>i.removeEventListener("popstate",e)}onHashChange(e){let i=$t().getGlobalEventTarget(this._doc,"window");return i.addEventListener("hashchange",e,!1),()=>i.removeEventListener("hashchange",e)}get href(){return this._location.href}get protocol(){return this._location.protocol}get hostname(){return this._location.hostname}get port(){return this._location.port}get pathname(){return this._location.pathname}get search(){return this._location.search}get hash(){return this._location.hash}set pathname(e){this._location.pathname=e}pushState(e,i,r){this._history.pushState(e,i,r)}replaceState(e,i,r){(r===""?this.href:new URL(r,this._doc.baseURI).href)===this.href?this._history.replaceState(e,i):this._history.replaceState(e,i,r)}forward(){this._history.forward()}back(){this._history.back()}historyGo(e=0){this._history.go(e)}getState(){return this._history.state}static \u0275fac=function(i){return new(i||t)};static \u0275prov=Z({token:t,factory:()=>new t,providedIn:"platform"})}return t})();function Mw(t,n){return t?n?t.endsWith("/")?n.startsWith("/")?t+n.slice(1):t+n:n.startsWith("/")?t+n:`${t}/${n}`:t:n}function Dw(t){let n=t.search(/#|\?|$/);return t[n-1]==="/"?t.slice(0,n-1)+t.slice(n):t}function ri(t){return t&&t[0]!=="?"?`?${t}`:t}var dl=(()=>{class t{historyGo(e){throw new Error("")}static \u0275fac=function(i){return new(i||t)};static \u0275prov=Z({token:t,factory:()=>m(KT),providedIn:"root"})}return t})(),YT=new g(""),KT=(()=>{class t extends dl{_platformLocation;_baseHref;_removeListenerFns=[];constructor(e,i){super(),this._platformLocation=e,this._baseHref=i??this._platformLocation.getBaseHrefFromDOM()??m(D).location?.origin??""}ngOnDestroy(){for(;this._removeListenerFns.length;)this._removeListenerFns.pop()()}onPopState(e){this._removeListenerFns.push(this._platformLocation.onPopState(e),this._platformLocation.onHashChange(e))}getBaseHref(){return this._baseHref}prepareExternalUrl(e){return Mw(this._baseHref,e)}path(e=!1){let i=this._platformLocation.pathname+ri(this._platformLocation.search),r=this._platformLocation.hash;return r&&e?`${i}${r}`:i}pushState(e,i,r,o){let a=this.prepareExternalUrl(r+ri(o));this._platformLocation.pushState(e,i,a)}replaceState(e,i,r,o){let a=this.prepareExternalUrl(r+ri(o));this._platformLocation.replaceState(e,i,a)}forward(){this._platformLocation.forward()}back(){this._platformLocation.back()}getState(){return this._platformLocation.getState()}historyGo(e=0){this._platformLocation.historyGo?.(e)}static \u0275fac=function(i){return new(i||t)(F(Lr),F(YT,8))};static \u0275prov=Z({token:t,factory:t.\u0275fac,providedIn:"root"})}return t})();var ul=(()=>{class t{_subject=new x;_basePath;_locationStrategy;_urlChangeListeners=[];_urlChangeSubscription=null;constructor(e){this._locationStrategy=e;let i=this._locationStrategy.getBaseHref();this._basePath=QT(Dw(Iw(i))),this._locationStrategy.onPopState(r=>{let o={url:this.path(!0),pop:!0,state:r.state,type:r.type};r.hasUAVisualTransition&&(o.hasUAVisualTransition=!0),this._subject.next(o)})}ngOnDestroy(){this._urlChangeSubscription?.unsubscribe(),this._urlChangeListeners=[]}path(e=!1){return this.normalize(this._locationStrategy.path(e))}getState(){return this._locationStrategy.getState()}isCurrentPathEqualTo(e,i=""){return this.path()==this.normalize(e+ri(i))}normalize(e){return t.stripTrailingSlash(XT(this._basePath,Iw(e)))}prepareExternalUrl(e){return e&&e[0]!=="/"&&(e="/"+e),this._locationStrategy.prepareExternalUrl(e)}go(e,i="",r=null){this._locationStrategy.pushState(r,"",e,i),this._notifyUrlChangeListeners(this.prepareExternalUrl(e+ri(i)),r)}replaceState(e,i="",r=null){this._locationStrategy.replaceState(r,"",e,i),this._notifyUrlChangeListeners(this.prepareExternalUrl(e+ri(i)),r)}forward(){this._locationStrategy.forward()}back(){this._locationStrategy.back()}historyGo(e=0){this._locationStrategy.historyGo?.(e)}onUrlChange(e){return this._urlChangeListeners.push(e),this._urlChangeSubscription??=this.subscribe(i=>{this._notifyUrlChangeListeners(i.url,i.state)}),()=>{let i=this._urlChangeListeners.indexOf(e);this._urlChangeListeners.splice(i,1),this._urlChangeListeners.length===0&&(this._urlChangeSubscription?.unsubscribe(),this._urlChangeSubscription=null)}}_notifyUrlChangeListeners(e="",i){this._urlChangeListeners.forEach(r=>r(e,i))}subscribe(e,i,r){return this._subject.subscribe({next:e,error:i??void 0,complete:r??void 0})}static normalizeQueryParams=ri;static joinWithSlash=Mw;static stripTrailingSlash=Dw;static \u0275fac=function(i){return new(i||t)(F(dl))};static \u0275prov=Z({token:t,factory:()=>ZT(),providedIn:"root"})}return t})();function ZT(){return new ul(F(dl))}function XT(t,n){if(!t||!n.startsWith(t))return n;let e=n.substring(t.length);return e===""||["/",";","?","#"].includes(e[0])?e:n}function Iw(t){return t.replace(/\/index\.html$/,"")}function QT(t){if(new RegExp("^(https?:)?//").test(t)){let[,e]=t.split(/\/\/[^\/]+/);return e}return t}var Xp=(()=>{class t{_viewContainerRef;_viewRef=null;ngTemplateOutletContext=null;ngTemplateOutlet=null;ngTemplateOutletInjector=null;injector=m(B);constructor(e){this._viewContainerRef=e}ngOnChanges(e){if(this._shouldRecreateView(e)){let i=this._viewContainerRef;if(this._viewRef&&i.remove(i.indexOf(this._viewRef)),!this.ngTemplateOutlet){this._viewRef=null;return}let r=this._createContextForwardProxy();this._viewRef=i.createEmbeddedView(this.ngTemplateOutlet,r,{injector:this._getInjector()})}}_getInjector(){return this.ngTemplateOutletInjector==="outlet"?this.injector:this.ngTemplateOutletInjector??void 0}_shouldRecreateView(e){return!!e.ngTemplateOutlet||!!e.ngTemplateOutletInjector}_createContextForwardProxy(){return new Proxy({},{set:(e,i,r)=>this.ngTemplateOutletContext?Reflect.set(this.ngTemplateOutletContext,i,r):!1,get:(e,i,r)=>{if(this.ngTemplateOutletContext)return Reflect.get(this.ngTemplateOutletContext,i,r)}})}static \u0275fac=function(i){return new(i||t)(We(Ht))};static \u0275dir=L({type:t,selectors:[["","ngTemplateOutlet",""]],inputs:{ngTemplateOutletContext:"ngTemplateOutletContext",ngTemplateOutlet:"ngTemplateOutlet",ngTemplateOutletInjector:"ngTemplateOutletInjector"},features:[Bt]})}return t})();function aa(t,n){n=encodeURIComponent(n);for(let e of t.split(";")){let i=e.indexOf("="),[r,o]=i==-1?[e,""]:[e.slice(0,i),e.slice(i+1)];if(r.trim()!==n)continue;let a=o;try{a=decodeURIComponent(o)}catch{}return a.length>1&&a[0]==='"'&&a[a.length-1]==='"'&&(a=a.slice(1,-1)),a}return null}var Qp="browser";function Nw(t){return t===Qp}var sa=class{_doc;constructor(n){this._doc=n}manager},ml=(()=>{class t extends sa{constructor(e){super(e)}supports(e){return!0}addEventListener(e,i,r,o){return e.addEventListener(i,r,o),()=>this.removeEventListener(e,i,r,o)}removeEventListener(e,i,r,o){return e.removeEventListener(i,r,o)}static \u0275fac=function(i){return new(i||t)(F(D))};static \u0275prov=Z({token:t,factory:t.\u0275fac})}return t})(),hl=new g(""),nf=(()=>{class t{_zone;_plugins;_eventNameToPlugin=new Map;constructor(e,i){this._zone=i,e.forEach(a=>{a.manager=this});let r=e.filter(a=>!(a instanceof ml));this._plugins=r.slice().reverse();let o=e.find(a=>a instanceof ml);o&&this._plugins.push(o)}addEventListener(e,i,r,o){return this._findPluginFor(i).addEventListener(e,i,r,o)}getZone(){return this._zone}_findPluginFor(e){let i=this._eventNameToPlugin.get(e);if(i)return i;if(i=this._plugins.find(o=>o.supports(e)),!i)throw new _(-5101,!1);return this._eventNameToPlugin.set(e,i),i}static \u0275fac=function(i){return new(i||t)(F(hl),F(k))};static \u0275prov=Z({token:t,factory:t.\u0275fac})}return t})(),Jp="ng-app-id";function Tw(t){for(let n of t)n.remove()}function Aw(t,n){let e=n.createElement("style");return e.textContent=t,e}function iA(t,n,e,i){let r=t.head?.querySelectorAll(`style[${Jp}="${n}"],link[${Jp}="${n}"]`);if(!r||r.length===0)return!1;for(let o of r)o.removeAttribute(Jp),o instanceof HTMLLinkElement?i.set(o.href.slice(o.href.lastIndexOf("/")+1),{usage:0,elements:[o]}):o.textContent&&e.set(o.textContent,{usage:0,elements:[o]});return!0}function tf(t,n){let e=n.createElement("link");return e.setAttribute("rel","stylesheet"),e.setAttribute("href",t),e}var rf=(()=>{class t{doc;appId;nonce;inline=new Map;external=new Map;hosts=new Set;constructor(e,i,r,o={}){this.doc=e,this.appId=i,this.nonce=r,iA(e,i,this.inline,this.external)&&this.hosts.add(e.head)}addStyles(e,i){for(let r of e)this.addUsage(r,this.inline,Aw);i?.forEach(r=>this.addUsage(r,this.external,tf))}removeStyles(e,i){for(let r of e)this.removeUsage(r,this.inline);i?.forEach(r=>this.removeUsage(r,this.external))}addUsage(e,i,r){let o=i.get(e);o?o.usage++:i.set(e,{usage:1,elements:[...this.hosts].map(a=>this.addElement(a,r(e,this.doc)))})}removeUsage(e,i){let r=i.get(e);r&&(r.usage--,r.usage<=0&&(Tw(r.elements),i.delete(e)))}ngOnDestroy(){for(let[,{elements:e}]of[...this.inline,...this.external])Tw(e);this.hosts.clear()}addHost(e){if(!this.hosts.has(e)){this.hosts.add(e);for(let[i,{elements:r}]of this.inline)r.push(this.addElement(e,Aw(i,this.doc)));for(let[i,{elements:r}]of this.external)r.push(this.addElement(e,tf(i,this.doc)))}}removeHost(e){this.hosts.delete(e);for(let i of[...this.inline.values(),...this.external.values()]){let r=[];for(let o of i.elements)o.parentNode===e?o.remove():r.push(o);i.elements=r}}addElement(e,i){return this.nonce&&i.setAttribute("nonce",this.nonce),e.appendChild(i)}static \u0275fac=function(i){return new(i||t)(F(D),F(lt),F(Zn,8),F(ki))};static \u0275prov=Z({token:t,factory:t.\u0275fac})}return t})(),ef={svg:"http://www.w3.org/2000/svg",xhtml:"http://www.w3.org/1999/xhtml",xlink:"http://www.w3.org/1999/xlink",xml:"http://www.w3.org/XML/1998/namespace",xmlns:"http://www.w3.org/2000/xmlns/",math:"http://www.w3.org/1998/Math/MathML"},of=/%COMP%/g;var Rw="%COMP%",rA=`_nghost-${Rw}`,oA=`_ngcontent-${Rw}`,aA=!0,sA=new g("",{factory:()=>aA}),cA=new g("");function lA(t){return oA.replace(of,t)}function dA(t){return rA.replace(of,t)}function Ow(t,n){return n.map(e=>e.replace(of,t))}var af=(()=>{class t{eventManager;sharedStylesHost;appId;removeStylesOnCompDestroy;doc;ngZone;nonce;tracingService;rendererByCompId=new Map;defaultRenderer;cssVarNamespace;constructor(e,i,r,o,a,s,c=null,l=null,d=null){this.eventManager=e,this.sharedStylesHost=i,this.appId=r,this.removeStylesOnCompDestroy=o,this.doc=a,this.ngZone=s,this.nonce=c,this.tracingService=l,this.cssVarNamespace=d??"",this.defaultRenderer=new ca(e,a,s,this.tracingService,this.cssVarNamespace)}createRenderer(e,i){if(!e||!i)return this.defaultRenderer;let r=this.getOrCreateRenderer(e,i);return r instanceof fl?r.applyToHost(e):r instanceof la&&r.applyStyles(),r}getOrCreateRenderer(e,i){let r=this.rendererByCompId,o=r.get(i.id);if(!o){let a=this.doc,s=this.ngZone,c=this.eventManager,l=this.sharedStylesHost,d=this.removeStylesOnCompDestroy,u=this.tracingService;switch(i.encapsulation){case tn.Emulated:o=new fl(c,l,i,this.appId,d,a,s,u,this.cssVarNamespace);break;case tn.ShadowDom:return new pl(c,e,i,a,s,this.nonce,u,this.cssVarNamespace,l);case tn.ExperimentalIsolatedShadowDom:return new pl(c,e,i,a,s,this.nonce,u,this.cssVarNamespace);default:o=new la(c,l,i,d,a,s,u,this.cssVarNamespace);break}r.set(i.id,o)}return o}ngOnDestroy(){this.rendererByCompId.clear()}componentReplaced(e){this.rendererByCompId.delete(e)}static \u0275fac=function(i){return new(i||t)(F(nf),F(Bi),F(lt),F(sA),F(D),F(k),F(Zn),F(fn,8),F(cA,8))};static \u0275prov=Z({token:t,factory:t.\u0275fac})}return t})(),ca=class{eventManager;doc;ngZone;tracingService;cssVarNamespace;data=Object.create(null);throwOnSyntheticProps=!0;constructor(n,e,i,r,o=""){this.eventManager=n,this.doc=e,this.ngZone=i,this.tracingService=r,this.cssVarNamespace=o}destroy(){}destroyNode=null;createElement(n,e){return e?this.doc.createElementNS(ef[e]||e,n):this.doc.createElement(n)}createComment(n){return this.doc.createComment(n)}createText(n){return this.doc.createTextNode(n)}appendChild(n,e){(kw(n)?n.content:n).appendChild(e)}insertBefore(n,e,i){if(n){let r=kw(n)?n.content:n;try{r.insertBefore(e,i)}catch(o){throw i!=null&&i.parentNode!==r?new _(-5106,!1):o}}}removeChild(n,e){e.remove()}selectRootElement(n,e){let i=typeof n=="string"?this.doc.querySelector(n):n;if(!i)throw new _(-5104,!1);return e||(i.textContent=""),i}parentNode(n){return n.parentNode}nextSibling(n){return n.nextSibling}setAttribute(n,e,i,r){if(r){e=r+":"+e;let o=ef[r];o?n.setAttributeNS(o,e,i):n.setAttribute(e,i)}else n.setAttribute(e,i)}removeAttribute(n,e,i){if(i){let r=ef[i];r?n.removeAttributeNS(r,e):n.removeAttribute(`${i}:${e}`)}else n.removeAttribute(e)}addClass(n,e){n.classList.add(e)}removeClass(n,e){n.classList.remove(e)}setStyle(n,e,i,r){let o=e.startsWith("--");o&&(e=e.replace("%NS%",this.cssVarNamespace)),o||r&(mn.DashCase|mn.Important)?n.style.setProperty(e,i,r&mn.Important?"important":""):n.style[e]=i}removeStyle(n,e,i){let r=e.startsWith("--");r&&(e=e.replace("%NS%",this.cssVarNamespace)),r||i&mn.DashCase?n.style.removeProperty(e):n.style[e]=""}setProperty(n,e,i){n!=null&&(n[e]=i)}setValue(n,e){n.nodeValue=e}listen(n,e,i,r){if(typeof n=="string"&&(n=$t().getGlobalEventTarget(this.doc,n),!n))throw new _(-5102,!1);let o=this.decoratePreventDefault(i);return this.tracingService?.wrapEventListener&&(o=this.tracingService.wrapEventListener(n,e,o)),this.eventManager.addEventListener(n,e,o,r)}decoratePreventDefault(n){return e=>{if(e==="__ngUnwrap__")return n;n(e)===!1&&e.preventDefault()}}};function kw(t){return t.tagName==="TEMPLATE"&&t.content!==void 0}var pl=class extends ca{hostEl;sharedStylesHost;shadowRoot;constructor(n,e,i,r,o,a,s,c,l){super(n,r,o,s,c),this.hostEl=e,this.sharedStylesHost=l,this.shadowRoot=e.attachShadow({mode:"open"}),this.sharedStylesHost&&this.sharedStylesHost.addHost(this.shadowRoot);let d=i.styles;d=Ow(i.id,d).map(f=>f.replace(/%NS%/g,c));for(let f of d){let p=document.createElement("style");a&&p.setAttribute("nonce",a),p.textContent=f,this.shadowRoot.appendChild(p)}let u=i.getExternalStyles?.();if(u)for(let f of u){let p=tf(f,r);a&&p.setAttribute("nonce",a),this.shadowRoot.appendChild(p)}}nodeOrShadowRoot(n){return n===this.hostEl?this.shadowRoot:n}appendChild(n,e){return super.appendChild(this.nodeOrShadowRoot(n),e)}insertBefore(n,e,i){return super.insertBefore(this.nodeOrShadowRoot(n),e,i)}removeChild(n,e){return super.removeChild(null,e)}parentNode(n){return this.nodeOrShadowRoot(super.parentNode(this.nodeOrShadowRoot(n)))}destroy(){this.sharedStylesHost&&this.sharedStylesHost.removeHost(this.shadowRoot)}},la=class extends ca{sharedStylesHost;removeStylesOnCompDestroy;styles;styleUrls;constructor(n,e,i,r,o,a,s,c,l){super(n,o,a,s,c),this.sharedStylesHost=e,this.removeStylesOnCompDestroy=r;let d=i.styles,u=l?Ow(l,d):d;this.styles=u.map(f=>f.replace(/%NS%/g,c)),this.styleUrls=i.getExternalStyles?.(l)}applyStyles(){this.sharedStylesHost.addStyles(this.styles,this.styleUrls)}destroy(){this.removeStylesOnCompDestroy&&ap.size===0&&this.sharedStylesHost.removeStyles(this.styles,this.styleUrls)}},fl=class extends la{contentAttr;hostAttr;constructor(n,e,i,r,o,a,s,c,l){let d=r+"-"+i.id;super(n,e,i,o,a,s,c,l,d),this.contentAttr=lA(d),this.hostAttr=dA(d)}applyToHost(n){this.applyStyles(),this.setAttribute(n,this.hostAttr,"")}createElement(n,e){let i=super.createElement(n,e);return super.setAttribute(i,this.contentAttr,""),i}};var gl=class t extends oa{supportsDOMEvents=!0;static makeCurrent(){Zp(new t)}onAndCancel(n,e,i,r){return n.addEventListener(e,i,r),()=>{n.removeEventListener(e,i,r)}}dispatchEvent(n,e){n.dispatchEvent(e)}remove(n){n.remove()}createElement(n,e){return e=e||this.getDefaultDocument(),e.createElement(n)}createHtmlDocument(){return document.implementation.createHTMLDocument("fakeTitle")}getDefaultDocument(){return document}isElementNode(n){return n.nodeType===Node.ELEMENT_NODE}isShadowRoot(n){return n instanceof DocumentFragment}getGlobalEventTarget(n,e){return e==="window"?window:e==="document"?n:e==="body"?n.body:null}getBaseHref(n){let e=uA();return e==null?null:mA(e)}resetBaseElement(){da=null}getUserAgent(){return window.navigator.userAgent}getCookie(n){return aa(document.cookie,n)}},da=null;function uA(){return da=da||document.head.querySelector("base"),da?da.getAttribute("href"):null}function mA(t){return new URL(t,document.baseURI).pathname}var Fw=["alt","control","meta","shift"],pA={"\b":"Backspace","	":"Tab","\x7F":"Delete","\x1B":"Escape",Del:"Delete",Esc:"Escape",Left:"ArrowLeft",Right:"ArrowRight",Up:"ArrowUp",Down:"ArrowDown",Menu:"ContextMenu",Scroll:"ScrollLock",Win:"OS"},fA={alt:t=>t.altKey,control:t=>t.ctrlKey,meta:t=>t.metaKey,shift:t=>t.shiftKey},Pw=(()=>{class t extends sa{constructor(e){super(e)}supports(e){return t.parseEventName(e)!=null}addEventListener(e,i,r,o){let a=t.parseEventName(i),s=t.eventCallback(a.fullKey,r,this.manager.getZone());return this.manager.getZone().runOutsideAngular(()=>$t().onAndCancel(e,a.domEventName,s,o))}static parseEventName(e){let i=e.toLowerCase().split("."),r=i.shift();if(i.length===0||!(r==="keydown"||r==="keyup"))return null;let o=t._normalizeKey(i.pop()),a="",s=i.indexOf("code");if(s>-1&&(i.splice(s,1),a="code."),Fw.forEach(l=>{let d=i.indexOf(l);d>-1&&(i.splice(d,1),a+=l+".")}),a+=o,i.length!=0||o.length===0)return null;let c={};return c.domEventName=r,c.fullKey=a,c}static matchEventFullKeyCode(e,i){let r=pA[e.key]||e.key,o="";return i.indexOf("code.")>-1&&(r=e.code,o="code."),r==null||!r?!1:(r=r.toLowerCase(),r===" "?r="space":r==="."&&(r="dot"),Fw.forEach(a=>{if(a!==r){let s=fA[a];s(e)&&(o+=a+".")}}),o+=r,o===i)}static eventCallback(e,i,r){return o=>{t.matchEventFullKeyCode(o,e)&&r.runGuarded(()=>i(o))}}static _normalizeKey(e){return e==="esc"?"escape":e}static \u0275fac=function(i){return new(i||t)(F(D))};static \u0275prov=Z({token:t,factory:t.\u0275fac})}return t})();async function sf(t,n,e){let i=E({rootComponent:t},hA(n,e));return Cw(i)}function hA(t,n){return{platformRef:n?.platformRef,appProviders:[..._A,...t?.providers??[]],platformProviders:bA}}function gA(){gl.makeCurrent()}function vA(){return new rt}function yA(){return Vm(document),document}var bA=[{provide:ki,useValue:Qp},{provide:nc,useValue:gA,multi:!0},{provide:D,useFactory:yA}];var _A=[{provide:Mo,useValue:"root"},{provide:rt,useFactory:vA},{provide:hl,useClass:ml,multi:!0},{provide:hl,useClass:Pw,multi:!0},af,{provide:Bi,useClass:rf},{provide:rf,useExisting:Bi},nf,{provide:Pe,useExisting:af},[]];var vn=class t{headers;normalizedNames=new Map;lazyInit;lazyUpdate=null;constructor(n){n?typeof n=="string"?this.lazyInit=()=>{this.headers=new Map,n.split(`
`).forEach(e=>{let i=e.indexOf(":");if(i>0){let r=e.slice(0,i),o=e.slice(i+1).trim();this.addHeaderEntry(r,o)}})}:typeof Headers<"u"&&n instanceof Headers?(this.headers=new Map,n.forEach((e,i)=>{this.addHeaderEntry(i,e)})):this.lazyInit=()=>{this.headers=new Map,Object.entries(n).forEach(([e,i])=>{this.setHeaderEntries(e,i)})}:this.headers=new Map}has(n){return this.init(),this.headers.has(n.toLowerCase())}get(n){this.init();let e=this.headers.get(n.toLowerCase());return e&&e.length>0?e[0]:null}keys(){return this.init(),Array.from(this.normalizedNames.values())}getAll(n){return this.init(),this.headers.get(n.toLowerCase())||null}append(n,e){return this.clone({name:n,value:e,op:"a"})}set(n,e){return this.clone({name:n,value:e,op:"s"})}delete(n,e){return this.clone({name:n,value:e,op:"d"})}maybeSetNormalizedName(n,e){this.normalizedNames.has(e)||this.normalizedNames.set(e,n)}init(){this.lazyInit&&(this.lazyInit instanceof t?this.copyFrom(this.lazyInit):this.lazyInit(),this.lazyInit=null,this.lazyUpdate&&(this.lazyUpdate.forEach(n=>this.applyUpdate(n)),this.lazyUpdate=null))}copyFrom(n){n.init();for(let[e,i]of n.headers.entries())this.headers.set(e,i),this.normalizedNames.set(e,n.normalizedNames.get(e))}clone(n){let e=new t;return e.lazyInit=this.lazyInit&&this.lazyInit instanceof t?this.lazyInit:this,e.lazyUpdate=(this.lazyUpdate||[]).concat([n]),e}applyUpdate(n){let e=n.name.toLowerCase();switch(n.op){case"a":case"s":let i=n.value;if(typeof i=="string"&&(i=[i]),i.length===0)return;this.maybeSetNormalizedName(n.name,e);let r=n.op==="a"?(this.headers.get(e)||[]).slice():[];r.push(...i),this.headers.set(e,r);break;case"d":let o=n.value;if(o===void 0)this.headers.delete(e),this.normalizedNames.delete(e);else{let a=Array.isArray(o)?o:[o],s=this.headers.get(e);if(!s)return;s=s.filter(c=>a.indexOf(c)===-1),s.length===0?(this.headers.delete(e),this.normalizedNames.delete(e)):this.headers.set(e,s)}break}}addHeaderEntry(n,e){let i=n.toLowerCase();this.maybeSetNormalizedName(n,i),this.headers.has(i)?this.headers.get(i).push(e):this.headers.set(i,[e])}setHeaderEntries(n,e){let i=(Array.isArray(e)?e:[e]).map(o=>o.toString()),r=n.toLowerCase();this.headers.set(r,i),this.maybeSetNormalizedName(n,r)}forEach(n){this.init(),Array.from(this.normalizedNames.keys()).forEach(e=>n(this.normalizedNames.get(e),this.headers.get(e)))}};var lf=class{map=new Map;set(n,e){return this.map.set(n,e),this}get(n){return this.map.has(n)||this.map.set(n,n.defaultValue()),this.map.get(n)}delete(n){return this.map.delete(n),this}has(n){return this.map.has(n)}keys(){return this.map.keys()}},df=class{encodeKey(n){return Lw(n)}encodeValue(n){return Lw(n)}decodeKey(n){return decodeURIComponent(n)}decodeValue(n){return decodeURIComponent(n)}};function wA(t,n){let e=new Map;return t.length>0&&t.replace(/^\?/,"").split("&").forEach(r=>{let o=r.indexOf("="),[a,s]=o==-1?[n.decodeKey(r),""]:[n.decodeKey(r.slice(0,o)),n.decodeValue(r.slice(o+1))],c=e.get(a)||[];c.push(s),e.set(a,c)}),e}var CA=/[&+#]/g;function Lw(t){return encodeURI(t).replace(CA,encodeURIComponent)}function vl(t){return`${t}`}var On=class t{map;encoder;updates=null;cloneFrom=null;constructor(n={}){if(this.encoder=n.encoder||new df,n.fromString){if(n.fromObject)throw new _(2805,!1);this.map=wA(n.fromString,this.encoder)}else n.fromObject?(this.map=new Map,Object.keys(n.fromObject).forEach(e=>{let i=n.fromObject[e],r=Array.isArray(i)?i.map(vl):[vl(i)];r.length>0&&this.map.set(e,r)})):this.map=null}has(n){return this.init(),this.map.has(n)}get(n){this.init();let e=this.map.get(n);return e?e[0]:null}getAll(n){return this.init(),this.map.get(n)||null}keys(){return this.init(),Array.from(this.map.keys())}append(n,e){return this.clone({param:n,value:e,op:"a"})}appendAll(n){let e=[];return Object.keys(n).forEach(i=>{let r=n[i];Array.isArray(r)?r.forEach(o=>{e.push({param:i,value:o,op:"a"})}):e.push({param:i,value:r,op:"a"})}),this.clone(e)}set(n,e){return this.clone({param:n,value:e,op:"s"})}delete(n,e){return this.clone({param:n,value:e,op:"d"})}toString(){return this.init(),this.keys().map(n=>{let e=this.encoder.encodeKey(n);return this.map.get(n).map(i=>e+"="+this.encoder.encodeValue(i)).join("&")}).filter(n=>n!=="").join("&")}clone(n){let e=new t({encoder:this.encoder});return e.cloneFrom=this.cloneFrom||this,e.updates=(this.updates||[]).concat(n),e}init(){if(this.map===null&&(this.map=new Map),this.cloneFrom!==null){this.cloneFrom.init();for(let[n,e]of this.cloneFrom.map.entries())this.map.set(n,e);this.updates.forEach(n=>{switch(n.op){case"a":case"s":let e=n.op==="a"?(this.map.get(n.param)||[]).slice():[];e.push(vl(n.value)),this.map.set(n.param,e);break;case"d":if(n.value!==void 0){let i=(this.map.get(n.param)||[]).slice(),r=i.indexOf(vl(n.value));r!==-1&&i.splice(r,1),i.length>0?this.map.set(n.param,i):this.map.delete(n.param)}else{this.map.delete(n.param);break}}}),this.cloneFrom=this.updates=null}}};function xA(t){switch(t){case"DELETE":case"GET":case"HEAD":case"OPTIONS":case"JSONP":return!1;default:return!0}}function Vw(t){return typeof ArrayBuffer<"u"&&t instanceof ArrayBuffer}function jw(t){return typeof Blob<"u"&&t instanceof Blob}function Bw(t){return typeof FormData<"u"&&t instanceof FormData}function EA(t){return typeof URLSearchParams<"u"&&t instanceof URLSearchParams}var cf="Content-Type",Hw="Accept",$w="text/plain",Gw="application/json",SA=`${Gw}, ${$w}, */*`,Vr=class t{url;body=null;headers;context;reportProgress=!1;reportUploadProgress=!1;reportDownloadProgress=!1;withCredentials=!1;credentials;keepalive=!1;cache;priority;mode;redirect;referrer;integrity;referrerPolicy;responseType="json";method;params;urlWithParams;transferCache;timeout;constructor(n,e,i,r){this.url=e,this.method=n.toUpperCase();let o;if(xA(this.method)||r?(this.body=i!==void 0?i:null,o=r):o=i,o){if(this.reportProgress=!!o.reportProgress,this.reportUploadProgress=!!o.reportUploadProgress,this.reportDownloadProgress=!!o.reportDownloadProgress,this.withCredentials=!!o.withCredentials,this.keepalive=!!o.keepalive,o.responseType&&(this.responseType=o.responseType),o.headers&&(this.headers=o.headers),o.context&&(this.context=o.context),o.params&&(this.params=o.params),o.priority&&(this.priority=o.priority),o.cache&&(this.cache=o.cache),o.credentials&&(this.credentials=o.credentials),typeof o.timeout=="number"){if(o.timeout<1||!Number.isInteger(o.timeout))throw new _(2822,"");this.timeout=o.timeout}o.mode&&(this.mode=o.mode),o.redirect&&(this.redirect=o.redirect),o.integrity&&(this.integrity=o.integrity),o.referrer!==void 0&&(this.referrer=o.referrer),o.referrerPolicy&&(this.referrerPolicy=o.referrerPolicy),this.transferCache=o.transferCache}if(this.headers??=new vn,this.context??=new lf,!this.params)this.params=new On,this.urlWithParams=e;else{let a=this.params.toString();if(a.length===0)this.urlWithParams=e;else{let s=e,c="",l=e.indexOf("#");l!==-1&&(c=e.substring(l),s=e.substring(0,l));let d=s.indexOf("?"),u=d===-1?"?":d<s.length-1?"&":"";this.urlWithParams=s+u+a+c}}}serializeBody(){return this.body===null?null:typeof this.body=="string"||Vw(this.body)||jw(this.body)||Bw(this.body)||EA(this.body)?this.body:this.body instanceof On?this.body.toString():typeof this.body=="object"||typeof this.body=="boolean"||Array.isArray(this.body)?JSON.stringify(this.body):this.body.toString()}detectContentTypeHeader(){return this.body===null||Bw(this.body)?null:jw(this.body)?this.body.type||null:Vw(this.body)?null:typeof this.body=="string"?$w:this.body instanceof On?"application/x-www-form-urlencoded;charset=UTF-8":typeof this.body=="object"||typeof this.body=="number"||typeof this.body=="boolean"?Gw:null}clone(n={}){let e=n.method||this.method,i=n.url||this.url,r=n.responseType||this.responseType,o=n.keepalive??this.keepalive,a=n.priority||this.priority,s=n.cache||this.cache,c=n.mode||this.mode,l=n.redirect||this.redirect,d=n.credentials||this.credentials,u=n.referrer??this.referrer,f=n.integrity||this.integrity,p=n.referrerPolicy||this.referrerPolicy,h=n.transferCache??this.transferCache,y=n.timeout??this.timeout,b=n.body!==void 0?n.body:this.body,N=n.withCredentials??this.withCredentials,T=n.reportProgress??this.reportProgress,Le=n.reportUploadProgress??this.reportUploadProgress,pt=n.reportDownloadProgress??this.reportDownloadProgress,ft=n.headers||this.headers,Ve=n.params||this.params,At=n.context??this.context;return n.setHeaders!==void 0&&(ft=Object.keys(n.setHeaders).reduce((Ct,at)=>Ct.set(at,n.setHeaders[at]),ft)),n.setParams&&(Ve=Object.keys(n.setParams).reduce((Ct,at)=>Ct.set(at,n.setParams[at]),Ve)),new t(e,i,b,{params:Ve,headers:ft,context:At,reportProgress:T,reportUploadProgress:Le,reportDownloadProgress:pt,responseType:r,withCredentials:N,transferCache:h,keepalive:o,cache:s,priority:a,timeout:y,mode:c,redirect:l,credentials:d,referrer:u,integrity:f,referrerPolicy:p})}},Gi=(function(t){return t[t.Sent=0]="Sent",t[t.UploadProgress=1]="UploadProgress",t[t.ResponseHeader=2]="ResponseHeader",t[t.DownloadProgress=3]="DownloadProgress",t[t.Response=4]="Response",t[t.User=5]="User",t})(Gi||{}),ua=class{headers;status;statusText;url;ok;type;redirected;responseType;constructor(n,e=200,i="OK"){this.headers=n.headers||new vn,this.status=n.status!==void 0?n.status:e,this.statusText=n.statusText||i,this.url=n.url||null,this.redirected=n.redirected,this.responseType=n.responseType,this.ok=this.status>=200&&this.status<300}},uf=class t extends ua{constructor(n={}){super(n)}type=Gi.ResponseHeader;clone(n={}){return new t({headers:n.headers||this.headers,status:n.status!==void 0?n.status:this.status,statusText:n.statusText||this.statusText,url:n.url||this.url||void 0})}},jr=class t extends ua{body;constructor(n={}){super(n),this.body=n.body!==void 0?n.body:null}type=Gi.Response;clone(n={}){return new t({body:n.body!==void 0?n.body:this.body,headers:n.headers||this.headers,status:n.status!==void 0?n.status:this.status,statusText:n.statusText||this.statusText,url:n.url||this.url||void 0,redirected:n.redirected??this.redirected,responseType:n.responseType??this.responseType})}},$i=class extends ua{name="HttpErrorResponse";message;error;ok=!1;constructor(n){super(n,0,"Unknown Error"),this.status>=200&&this.status<300?this.message=`Http failure during parsing for ${n.url||"(unknown url)"}`:this.message=`Http failure response for ${n.url||"(unknown url)"}: ${n.status} ${n.statusText}`,this.error=n.error||null}},DA=200;var IA=/^\)\]\}',?\n/,B5=1024*1024,MA=new g("",{factory:()=>null}),NA=(()=>{class t{fetchImpl=m(mf,{optional:!0})?.fetch??((...e)=>globalThis.fetch(...e));ngZone=m(k);destroyRef=m(Ne);maxResponseSize=m(MA);handle(e){return new $(i=>{if(this.destroyRef.destroyed){i.unsubscribe();return}let r=new AbortController,o=!1,a={next:l=>{this.destroyRef.destroyed||(l.type===Gi.Response&&(o=!0),i.next(l))},error:l=>{this.destroyRef.destroyed||(o=!0,i.error(l))},complete:()=>{this.destroyRef.destroyed||(o=!0,i.complete())}},s=this.destroyRef.onDestroy(()=>{i.unsubscribe()});this.doRequest(e,r.signal,a).then(pf,l=>a.error(new $i({error:l})));let c;return e.timeout&&(c=this.ngZone.runOutsideAngular(()=>setTimeout(()=>{r.signal.aborted||r.abort(new DOMException("signal timed out","TimeoutError"))},e.timeout))),()=>{s(),c!==void 0&&clearTimeout(c),!o&&!r.signal.aborted&&r.abort()}})}async doRequest(e,i,r){let o=this.createRequestInit(e),a;try{let b=this.ngZone.runOutsideAngular(()=>this.fetchImpl(e.urlWithParams,E({signal:i},o)));TA(b),r.next({type:Gi.Sent}),a=await b}catch(b){r.error(new $i({error:b,status:b.status??0,statusText:b.statusText,url:e.urlWithParams,headers:b.headers}));return}if(this.destroyRef.destroyed){await a.body?.cancel();return}let s=new vn(a.headers),c=a.statusText,l=a.url||e.urlWithParams,d=a.status,u=null,f=e.reportProgress||e.reportDownloadProgress;if(f&&r.next(new uf({headers:s,status:d,statusText:c,url:l})),a.body){let b=a.headers.get(cf)??"",N=a.headers.get("content-length"),T=N!==null?Number(N):NaN;this.maxResponseSize!==null&&Number.isFinite(T)&&T>this.maxResponseSize&&(await a.body.cancel(),zw(this.maxResponseSize));let Le=[],pt=a.body.getReader(),ft=0,Ve,At,Ct=typeof Zone<"u"&&Zone.current,at=!1;if(await this.ngZone.runOutsideAngular(async()=>{for(;;){if(this.destroyRef.destroyed){await pt.cancel(),at=!0;break}let{done:W,value:v}=await pt.read();if(this.destroyRef.destroyed){W||await pt.cancel(),at=!0;break}if(W)break;if(Le.push(v),ft+=v.length,this.maxResponseSize!==null&&ft>this.maxResponseSize&&(await pt.cancel(),zw(this.maxResponseSize)),f){At=e.responseType==="text"?(At??"")+(Ve??=Uw(b)).decode(v,{stream:!0}):void 0;let Y=()=>r.next({type:Gi.DownloadProgress,total:Number.isFinite(T)?T:void 0,loaded:ft,partialText:At});Ct?Ct.run(Y):Y()}}}),at)return;let S=this.concatChunks(Le,ft);try{u=this.parseBody(e,S,b,d)}catch(W){r.error(new $i({error:W,headers:new vn(a.headers),status:a.status,statusText:a.statusText,url:a.url||e.urlWithParams}));return}}d===0&&(d=u?DA:0);let p=d>=200&&d<300,h=a.redirected,y=a.type;p?(r.next(new jr({body:u,headers:s,status:d,statusText:c,url:l,redirected:h,responseType:y})),r.complete()):r.error(new $i({error:u,headers:s,status:d,statusText:c,url:l,redirected:h,responseType:y}))}parseBody(e,i,r,o){switch(e.responseType){case"json":let a=new TextDecoder().decode(i).replace(IA,"");if(a==="")return null;try{return JSON.parse(a)}catch(s){if(o<200||o>=300)return a;throw s}case"text":return Uw(r).decode(i);case"blob":return new Blob([i],{type:r});case"arraybuffer":return i.buffer}}createRequestInit(e){if(e.reportUploadProgress)throw new _(2824,!1);let i={},r;if(r=e.credentials,e.withCredentials&&(r="include"),e.headers.forEach((o,a)=>i[o]=a.join(",")),e.headers.has(Hw)||(i[Hw]=SA),!e.headers.has(cf)){let o=e.detectContentTypeHeader();o!==null&&(i[cf]=o)}return{body:e.serializeBody(),method:e.method,headers:i,credentials:r,keepalive:e.keepalive,cache:e.cache,priority:e.priority,mode:e.mode,redirect:e.redirect,referrer:e.referrer,integrity:e.integrity,referrerPolicy:e.referrerPolicy}}concatChunks(e,i){let r=new Uint8Array(i),o=0;for(let a of e)r.set(a,o),o+=a.length;return r}static \u0275fac=function(i){return new(i||t)};static \u0275prov=R({token:t,factory:t.\u0275fac})}return t})(),mf=class{};function pf(){}function TA(t){t.then(pf,pf)}function zw(t){throw new _(-2825,!1)}var AA=/charset=\s*["']?([^;"'\s]+)["']?/i;function Uw(t){let n=t.match(AA);if(n!==null)try{return new TextDecoder(n[1])}catch{}return new TextDecoder}var kA=new g("",{factory:()=>!0}),RA="XSRF-TOKEN",OA=new g("",{factory:()=>RA}),FA="X-XSRF-TOKEN",PA=new g("",{factory:()=>FA}),LA=(()=>{class t{cookieName=m(OA);doc=m(D);lastCookieString="";lastToken=null;parseCount=0;getToken(){let e=this.doc.cookie||"";return e!==this.lastCookieString&&(this.parseCount++,this.lastToken=aa(e,this.cookieName),this.lastCookieString=e),this.lastToken}static \u0275fac=function(i){return new(i||t)};static \u0275prov=R({token:t,factory:t.\u0275fac})}return t})(),VA=(()=>{class t{static \u0275fac=function(i){return new(i||t)};static \u0275prov=Z({token:t,factory:function(i){let r=null;return i?r=new(i||t):r=F(LA),r},providedIn:"root"})}return t})();function jA(t,n){if(!m(kA)||t.method==="GET"||t.method==="HEAD"||t.method==="QUERY")return n(t);try{let r=m(Lr).href,{origin:o}=new URL(r),{origin:a}=new URL(t.url,o);if(o!==a)return n(t)}catch{return n(t)}let e=m(VA).getToken(),i=m(PA);return e!=null&&!t.headers.has(i)&&(t=t.clone({headers:t.headers.set(i,e)})),n(t)}function BA(t,n){return n(t)}function HA(t,n,e){return(i,r)=>hr(e,()=>n(i,o=>t(o,r)))}var zA=new g("",{factory:()=>[jA]}),ff=new g(""),UA=new g("",{factory:()=>!0});var $A=(()=>{class t{static \u0275fac=function(i){return new(i||t)};static \u0275prov=Z({token:t,factory:function(i){let r=null;return i?r=new(i||t):r=F(NA),r},providedIn:"root"})}return t})();var GA=(()=>{class t{backend;injector;chain=null;pendingTasks=m(Cr);contributeToStability=m(UA);destroyRef=m(Ne);constructor(e,i){this.backend=e,this.injector=i}handle(e){if(this.chain===null){let r=this.injector.get(Ww,null,{skipSelf:!0}),o=r!==null&&this.backend===r,a=this.injector.get(ff,[],o?{self:!0}:void 0),s=Array.from(new Set([...this.injector.get(zA),...a]));this.chain=s.reduceRight((c,l)=>HA(c,l,this.injector),BA)}let i=this.chain;if(this.contributeToStability&&!this.destroyRef.destroyed){let r=this.pendingTasks.add(),o=this.destroyRef.onDestroy(r),a=()=>{o(),r()};try{return Ce(()=>i(e,s=>this.backend.handle(s))).pipe(ho(a))}catch(s){throw a(),s}}else return Ce(()=>i(e,r=>this.backend.handle(r)))}static \u0275fac=function(i){return new(i||t)(F($A),F(Oe))};static \u0275prov=Z({token:t,factory:t.\u0275fac,providedIn:"root"})}return t})(),Ww=(()=>{class t{static \u0275fac=function(i){return new(i||t)};static \u0275prov=Z({token:t,factory:function(i){let r=null;return i?r=new(i||t):r=F(GA),r},providedIn:"root"})}return t})();function yl(t,n){return E({body:n},t)}var hf=(()=>{class t{handler;constructor(e){this.handler=e}request(e,i,r={}){let o;if(e instanceof Vr)o=e;else{let c;r.headers instanceof vn?c=r.headers:c=new vn(r.headers);let l;r.params&&(r.params instanceof On?l=r.params:l=new On({fromObject:r.params})),o=new Vr(e,i,r.body!==void 0?r.body:null,{headers:c,context:r.context,params:l,reportProgress:r.reportProgress,reportUploadProgress:r.reportUploadProgress,reportDownloadProgress:r.reportDownloadProgress,responseType:r.responseType||"json",withCredentials:r.withCredentials,transferCache:r.transferCache,keepalive:r.keepalive,priority:r.priority,cache:r.cache,mode:r.mode,redirect:r.redirect,credentials:r.credentials,referrer:r.referrer,referrerPolicy:r.referrerPolicy,integrity:r.integrity,timeout:r.timeout})}let a=et(o).pipe(Pd(c=>this.handler.handle(c)));if(e instanceof Vr||r.observe==="events")return a;let s=a.pipe(st(c=>c instanceof jr));switch(r.observe||"body"){case"body":switch(o.responseType){case"arraybuffer":return s.pipe(fe(c=>{if(c.body!==null&&!(c.body instanceof ArrayBuffer))throw new _(2806,!1);return c.body}));case"blob":return s.pipe(fe(c=>{if(c.body!==null&&!(c.body instanceof Blob))throw new _(2807,!1);return c.body}));case"text":return s.pipe(fe(c=>{if(c.body!==null&&typeof c.body!="string")throw new _(2808,!1);return c.body}));default:return s.pipe(fe(c=>c.body))}case"response":return s;default:throw new _(2809,!1)}}delete(e,i={}){return this.request("DELETE",e,i)}get(e,i={}){return this.request("GET",e,i)}head(e,i={}){return this.request("HEAD",e,i)}jsonp(e,i){return this.request("JSONP",e,{params:new On().append(i,"JSONP_CALLBACK"),observe:"body",responseType:"json"})}options(e,i={}){return this.request("OPTIONS",e,i)}patch(e,i,r={}){return this.request("PATCH",e,yl(r,i))}post(e,i,r={}){return this.request("POST",e,yl(r,i))}query(e,i,r={}){return this.request("QUERY",e,yl(r,i))}put(e,i,r={}){return this.request("PUT",e,yl(r,i))}static \u0275fac=function(i){return new(i||t)(F(Ww))};static \u0275prov=Z({token:t,factory:t.\u0275fac,providedIn:"root"})}return t})();var WA=new g(""),qA="b",YA="h",KA="s",ZA="st",XA="u",QA="rt",gf=new g(""),JA=["GET","HEAD","QUERY"];function Zw(t,n){let{isCacheActive:e,filter:i,includePostRequests:r,includeRequestsWithAuthHeaders:o,includeRequestsWithCredentials:a,includeNonCacheableRequests:s}=n,{transferCache:c,method:l}=t;return!(!e||c===!1||l==="POST"&&!r&&!c||l!=="POST"&&!JA.includes(l)||!o&&tk(t)||!a&&ok(t)||!s&&(ik(t.headers)||rk(t.cache))||i?.(t)===!1)}function Xw(t,n,e,i,r,o=!1){if(!o&&!Zw(t,n))return null;if(i)throw new _(2803,!1);if(!r){let y=t.url;r=Qw(t,y)}let a=e.get(r,null);if(!a)return null;let{[qA]:s,[QA]:c,[YA]:l,[KA]:d,[ZA]:u,[XA]:f}=a,p=s;switch(c){case"arraybuffer":p=Yw(s);break;case"blob":p=new Blob([Yw(s)]);break}let h=new vn(l);return new jr({body:p,headers:h,status:d,statusText:u,url:f})}function ek(t,n){let e=m(gf);if(!Zw(t,e))return n(t);let i=m(Xn),r=m(WA,{optional:!0}),o=t.url,a=Qw(t,o),s=Xw(t,e,i,null,a,!0);return s?et(s):n(t)}function tk(t){let n=t.headers;return n.has("authorization")||n.has("proxy-authorization")||n.has("cookie")}var nk=new Set(["no-store","private","no-cache"]);function ik(t){let n=t.getAll("cache-control");return n?n.some(e=>e.split(",").some(i=>{let r=i.split("=",1)[0].trim().toLowerCase();return nk.has(r)})):!1}function rk(t){return t==="no-cache"||t==="no-store"}function ok(t){let{withCredentials:n,credentials:e}=t;return n||e==="include"||e==="same-origin"}function qw(t){let n=new URLSearchParams(t instanceof URLSearchParams?t:t.toString());return n.sort(),n.toString()}function Qw(t,n){let{params:e,method:i,responseType:r}=t,o=qw(e),a=t.serializeBody();a instanceof URLSearchParams?a=qw(a):typeof a!="string"&&(a="");let s=[i,r,n,a,o].join("\0"),c=sk(s);return c}function Yw(t){let n=atob(t);return Uint8Array.from(n,i=>i.charCodeAt(0)).buffer}function Jw(t){return[{provide:gf,useFactory:()=>(rn("NgHttpTransferCache"),te(E({isCacheActive:!0},t),{readCache:Xw}))},{provide:ff,useValue:ek,multi:!0},{provide:kn,multi:!0,useFactory:()=>{let n=m(qe),e=m(gf);return()=>{n.whenStable().then(()=>{e.isCacheActive=!1})}}}]}var ak=new Uint32Array([1116352408,1899447441,3049323471,3921009573,961987163,1508970993,2453635748,2870763221,3624381080,310598401,607225278,1426881987,1925078388,2162078206,2614888103,3248222580,3835390401,4022224774,264347078,604807628,770255983,1249150122,1555081692,1996064986,2554220882,2821834349,2952996808,3210313671,3336571891,3584528711,113926993,338241895,666307205,773529912,1294757372,1396182291,1695183700,1986661051,2177026350,2456956037,2730485921,2820302411,3259730800,3345764771,3516065817,3600352804,4094571909,275423344,430227734,506948616,659060556,883997877,958139571,1322822218,1537002063,1747873779,1955562222,2024104815,2227730452,2361852424,2428436474,2756734187,3204031479,3329325298]),Kw;function sk(t){Kw??=new TextEncoder;let n=Kw.encode(t),e=1779033703,i=3144134277,r=1013904242,o=2773480762,a=1359893119,s=2600822924,c=528734635,l=1541459225,d=n.length*8,u=(n.length+8>>6)+1<<6,f=new Uint8Array(u);f.set(n),f[n.length]=128;let p=new DataView(f.buffer),h=d>>>0,y=d/4294967296>>>0;p.setUint32(u-8,y,!1),p.setUint32(u-4,h,!1);let b=new Uint32Array(64);for(let N=0;N<u;N+=64){for(let S=0;S<16;S++)b[S]=p.getUint32(N+S*4,!1);for(let S=16;S<64;S++){let W=b[S-15],v=((W>>>7|W<<25)^(W>>>18|W<<14)^W>>>3)>>>0,Y=b[S-2],je=((Y>>>17|Y<<15)^(Y>>>19|Y<<13)^Y>>>10)>>>0;b[S]=b[S-16]+v+b[S-7]+je>>>0}let T=e,Le=i,pt=r,ft=o,Ve=a,At=s,Ct=c,at=l;for(let S=0;S<64;S++){let W=((Ve>>>6|Ve<<26)^(Ve>>>11|Ve<<21)^(Ve>>>25|Ve<<7))>>>0,v=(Ve&At^~Ve&Ct)>>>0,Y=at+W+v+ak[S]+b[S]>>>0,je=((T>>>2|T<<30)^(T>>>13|T<<19)^(T>>>22|T<<10))>>>0,vd=(T&Le^T&pt^Le&pt)>>>0,pE=je+vd>>>0;at=Ct,Ct=At,At=Ve,Ve=ft+Y>>>0,ft=pt,pt=Le,Le=T,T=Y+pE>>>0}e=e+T>>>0,i=i+Le>>>0,r=r+pt>>>0,o=o+ft>>>0,a=a+Ve>>>0,s=s+At>>>0,c=c+Ct>>>0,l=l+at>>>0}return[e,i,r,o,a,s,c,l].map(N=>N.toString(16).padStart(8,"0")).join("")}var bl=(function(t){return t[t.NoHttpTransferCache=0]="NoHttpTransferCache",t[t.HttpTransferCacheOptions=1]="HttpTransferCacheOptions",t[t.I18nSupport=2]="I18nSupport",t[t.EventReplay=3]="EventReplay",t[t.IncrementalHydration=4]="IncrementalHydration",t[t.NoIncrementalHydration=5]="NoIncrementalHydration",t})(bl||{});function eC(...t){let n=[],e=new Set;for(let{\u0275providers:r,\u0275kind:o}of t)e.add(o),r.length&&n.push(r);let i=e.has(bl.HttpTransferCacheOptions);return sn([[],[],_w(),e.has(bl.NoHttpTransferCache)||i?[]:Jw({}),e.has(bl.NoIncrementalHydration)?[]:ww(),n,{provide:Jc,useValue:{isActive:!0}},{provide:kn,multi:!0,useFactory:()=>{let r=m(qe),o=m(Jc);return()=>{r.whenStable().then(()=>{o.isActive=!1})}}}])}var ma=(()=>{class t{static \u0275fac=function(i){return new(i||t)};static \u0275prov=Z({token:t,factory:function(i){let r=null;return i?r=new(i||t):r=F(ck),r},providedIn:"root"})}return t})(),ck=(()=>{class t extends ma{_doc=m(D);sanitize(e,i){if(i==null)return null;switch(e){case He.NONE:return i;case He.HTML:return ei(i,"HTML")?jt(i):ep(this._doc,String(i)).toString();case He.STYLE:return ei(i,"Style")?jt(i):i;case He.SCRIPT:if(ei(i,"Script"))return jt(i);throw new _(5200,!1);case He.URL:return ei(i,"URL")?jt(i):Qo(String(i));case He.RESOURCE_URL:if(ei(i,"ResourceURL"))return jt(i);throw new _(-5201,!1);default:throw new _(5202,!1)}}bypassSecurityTrustHtml(e){return Km(e)}bypassSecurityTrustStyle(e){return Zm(e)}bypassSecurityTrustScript(e){return Xm(e)}bypassSecurityTrustUrl(e){return Qm(e)}bypassSecurityTrustResourceUrl(e){return Jm(e)}static \u0275fac=function(i){return new(i||t)};static \u0275prov=R({token:t,factory:t.\u0275fac})}return t})();var tC={providers:[Au(),eC()]};var vf=class{_document;_textarea;constructor(n,e){this._document=e;let i=this._textarea=this._document.createElement("textarea"),r=i.style;r.position="fixed",r.top=r.opacity="0",r.left="-999em",i.setAttribute("aria-hidden","true"),i.value=n,i.readOnly=!0,(this._document.fullscreenElement||this._document.body).appendChild(i)}copy(){let n=this._textarea,e=!1;try{if(n){let i=this._document.activeElement;n.select(),n.setSelectionRange(0,n.value.length),e=this._document.execCommand("copy"),i&&i.focus()}}catch{}return e}destroy(){let n=this._textarea;n&&(n.remove(),this._textarea=void 0)}},nC=(()=>{class t{_document=m(D);copy(e){let i=this.beginCopy(e),r=i.copy();return i.destroy(),r}beginCopy(e){return new vf(e,this._document)}static \u0275fac=function(i){return new(i||t)};static \u0275prov=R({token:t,factory:t.\u0275fac})}return t})();function pa(t){return t.buttons===0||t.detail===0}function fa(t){let n=t.touches&&t.touches[0]||t.changedTouches&&t.changedTouches[0];return!!n&&n.identifier===-1&&(n.radiusX==null||n.radiusX===1)&&(n.radiusY==null||n.radiusY===1)}var yf;function iC(){if(yf==null){let t=typeof document<"u"?document.head:null;yf=!!(t&&(t.createShadowRoot||t.attachShadow))}return yf}function bf(t){if(iC()){let n=t.getRootNode?t.getRootNode():null;if(typeof ShadowRoot<"u"&&ShadowRoot&&n instanceof ShadowRoot)return n}return null}function bt(t){if(t.composedPath)try{return t.composedPath()[0]}catch{}return t.target}var _f;try{_f=typeof Intl<"u"&&Intl.v8BreakIterator}catch{_f=!1}var pe=(()=>{class t{_platformId=m(ki);isBrowser=this._platformId?Nw(this._platformId):typeof document=="object"&&!!document;EDGE=this.isBrowser&&/(edge)/i.test(navigator.userAgent);TRIDENT=this.isBrowser&&/(msie|trident)/i.test(navigator.userAgent);BLINK=this.isBrowser&&!!(window.chrome||_f)&&typeof CSS<"u"&&!this.EDGE&&!this.TRIDENT;WEBKIT=this.isBrowser&&/AppleWebKit/i.test(navigator.userAgent)&&!this.BLINK&&!this.EDGE&&!this.TRIDENT;IOS=this.isBrowser&&/iPad|iPhone|iPod/.test(navigator.userAgent)&&!("MSStream"in window);FIREFOX=this.isBrowser&&/(firefox|minefield)/i.test(navigator.userAgent);ANDROID=this.isBrowser&&/android/i.test(navigator.userAgent)&&!this.TRIDENT;SAFARI=this.isBrowser&&/safari/i.test(navigator.userAgent)&&this.WEBKIT;static \u0275fac=function(i){return new(i||t)};static \u0275prov=R({token:t,factory:t.\u0275fac})}return t})();var ha;function rC(){if(ha==null&&typeof window<"u")try{window.addEventListener("test",null,Object.defineProperty({},"passive",{get:()=>ha=!0}))}finally{ha=ha||!1}return ha}function Br(t){return rC()?t:!!t.capture}function Hr(t,n=0){return oC(t)?Number(t):arguments.length===2?n:0}function oC(t){return!isNaN(parseFloat(t))&&!isNaN(Number(t))}function Tt(t){return t instanceof H?t.nativeElement:t}var aC=new g("cdk-input-modality-detector-options"),sC={ignoreKeys:[18,17,224,91,16]},cC=650,wf={passive:!0,capture:!0},lC=(()=>{class t{_platform=m(pe);_listenerCleanups;modalityDetected;modalityChanged;get mostRecentModality(){return this._modality.value}_mostRecentTarget=null;_modality=new gi(null);_options;_lastTouchMs=0;_onKeydown=e=>{this._options?.ignoreKeys?.some(i=>i===e.keyCode)||(this._modality.next("keyboard"),this._mostRecentTarget=bt(e))};_onMousedown=e=>{Date.now()-this._lastTouchMs<cC||(this._modality.next(pa(e)?"keyboard":"mouse"),this._mostRecentTarget=bt(e))};_onTouchstart=e=>{if(fa(e)){this._modality.next("keyboard");return}this._lastTouchMs=Date.now(),this._modality.next("touch"),this._mostRecentTarget=bt(e)};constructor(){let e=m(k),i=m(D),r=m(aC,{optional:!0});if(this._options=E(E({},sC),r),this.modalityDetected=this._modality.pipe(vo(1)),this.modalityChanged=this.modalityDetected.pipe(Cs()),this._platform.isBrowser){let o=m(Pe).createRenderer(null,null);this._listenerCleanups=e.runOutsideAngular(()=>[o.listen(i,"keydown",this._onKeydown,wf),o.listen(i,"mousedown",this._onMousedown,wf),o.listen(i,"touchstart",this._onTouchstart,wf)])}}ngOnDestroy(){this._modality.complete(),this._listenerCleanups?.forEach(e=>e())}static \u0275fac=function(i){return new(i||t)};static \u0275prov=R({token:t,factory:t.\u0275fac})}return t})(),ga=(function(t){return t[t.IMMEDIATE=0]="IMMEDIATE",t[t.EVENTUAL=1]="EVENTUAL",t})(ga||{}),dC=new g("cdk-focus-monitor-default-options"),_l=Br({passive:!0,capture:!0}),Wi=(()=>{class t{_ngZone=m(k);_platform=m(pe);_inputModalityDetector=m(lC);_origin=null;_lastFocusOrigin=null;_windowFocused=!1;_windowFocusTimeoutId;_originTimeoutId;_originFromTouchInteraction=!1;_elementInfo=new Map;_monitoredElementCount=0;_rootNodeFocusListenerCount=new Map;_detectionMode;_windowFocusListener=()=>{this._windowFocused=!0,this._windowFocusTimeoutId=setTimeout(()=>this._windowFocused=!1)};_document=m(D);_stopInputModalityDetector=new x;constructor(){let e=m(dC,{optional:!0});this._detectionMode=e?.detectionMode||ga.IMMEDIATE}_rootNodeFocusAndBlurListener=e=>{let i=bt(e);for(let r=i;r;r=r.parentElement)e.type==="focus"?this._onFocus(e,r):this._onBlur(e,r)};monitor(e,i=!1){let r=Tt(e);if(!this._platform.isBrowser||r.nodeType!==1)return et();let o=bf(r)||this._document,a=this._elementInfo.get(r);if(a)return i&&(a.checkChildren=!0),a.subject;let s={checkChildren:i,subject:new x,rootNode:o};return this._elementInfo.set(r,s),this._registerGlobalListeners(s),s.subject}stopMonitoring(e){let i=Tt(e),r=this._elementInfo.get(i);r&&(r.subject.complete(),this._setClasses(i),this._elementInfo.delete(i),this._removeGlobalListeners(r))}focusVia(e,i,r){let o=Tt(e),a=this._document.activeElement;o===a?this._getClosestElementsInfo(o).forEach(([s,c])=>this._originChanged(s,i,c)):(this._setOrigin(i),typeof o.focus=="function"&&o.focus(r))}ngOnDestroy(){this._elementInfo.forEach((e,i)=>this.stopMonitoring(i))}_getWindow(){return this._document.defaultView||window}_getFocusOrigin(e){return this._origin?this._originFromTouchInteraction?this._shouldBeAttributedToTouch(e)?"touch":"program":this._origin:this._windowFocused&&this._lastFocusOrigin?this._lastFocusOrigin:e&&this._isLastInteractionFromInputLabel(e)?"mouse":"program"}_shouldBeAttributedToTouch(e){return this._detectionMode===ga.EVENTUAL||!!e?.contains(this._inputModalityDetector._mostRecentTarget)}_setClasses(e,i){e.classList.toggle("cdk-focused",!!i),e.classList.toggle("cdk-touch-focused",i==="touch"),e.classList.toggle("cdk-keyboard-focused",i==="keyboard"),e.classList.toggle("cdk-mouse-focused",i==="mouse"),e.classList.toggle("cdk-program-focused",i==="program")}_setOrigin(e,i=!1){this._ngZone.runOutsideAngular(()=>{if(this._origin=e,this._originFromTouchInteraction=e==="touch"&&i,this._detectionMode===ga.IMMEDIATE){clearTimeout(this._originTimeoutId);let r=this._originFromTouchInteraction?cC:1;this._originTimeoutId=setTimeout(()=>this._origin=null,r)}})}_onFocus(e,i){let r=this._elementInfo.get(i),o=bt(e);!r||!r.checkChildren&&i!==o||this._originChanged(i,this._getFocusOrigin(o),r)}_onBlur(e,i){let r=this._elementInfo.get(i);!r||r.checkChildren&&e.relatedTarget instanceof Node&&i.contains(e.relatedTarget)||(this._setClasses(i),this._emitOrigin(r,null))}_emitOrigin(e,i){e.subject.observers.length&&this._ngZone.run(()=>e.subject.next(i))}_registerGlobalListeners(e){if(!this._platform.isBrowser)return;let i=e.rootNode,r=this._rootNodeFocusListenerCount.get(i)||0;r||this._ngZone.runOutsideAngular(()=>{i.addEventListener("focus",this._rootNodeFocusAndBlurListener,_l),i.addEventListener("blur",this._rootNodeFocusAndBlurListener,_l)}),this._rootNodeFocusListenerCount.set(i,r+1),++this._monitoredElementCount===1&&(this._ngZone.runOutsideAngular(()=>{this._getWindow().addEventListener("focus",this._windowFocusListener)}),this._inputModalityDetector.modalityDetected.pipe(ve(this._stopInputModalityDetector)).subscribe(o=>{this._setOrigin(o,!0)}))}_removeGlobalListeners(e){let i=e.rootNode;if(this._rootNodeFocusListenerCount.has(i)){let r=this._rootNodeFocusListenerCount.get(i);r>1?this._rootNodeFocusListenerCount.set(i,r-1):(i.removeEventListener("focus",this._rootNodeFocusAndBlurListener,_l),i.removeEventListener("blur",this._rootNodeFocusAndBlurListener,_l),this._rootNodeFocusListenerCount.delete(i))}--this._monitoredElementCount||(this._getWindow().removeEventListener("focus",this._windowFocusListener),this._stopInputModalityDetector.next(),clearTimeout(this._windowFocusTimeoutId),clearTimeout(this._originTimeoutId))}_originChanged(e,i,r){this._setClasses(e,i),this._emitOrigin(r,i),this._lastFocusOrigin=i}_getClosestElementsInfo(e){let i=[];return this._elementInfo.forEach((r,o)=>{(o===e||r.checkChildren&&o.contains(e))&&i.push([o,r])}),i}_isLastInteractionFromInputLabel(e){let{_mostRecentTarget:i,mostRecentModality:r}=this._inputModalityDetector;if(r!=="mouse"||!i||i===e||e.nodeName!=="INPUT"&&e.nodeName!=="TEXTAREA"||e.disabled)return!1;let o=e.labels;if(o){for(let a=0;a<o.length;a++)if(o[a].contains(i))return!0}return!1}static \u0275fac=function(i){return new(i||t)};static \u0275prov=R({token:t,factory:t.\u0275fac})}return t})();var wl=new WeakMap,mt=(()=>{class t{_appRef;_injector=m(B);_environmentInjector=m(Oe);load(e){let i=this._appRef=this._appRef||this._injector.get(qe),r=wl.get(i);r||(r={loaders:new Set,refs:[]},wl.set(i,r),i.onDestroy(()=>{wl.get(i)?.refs.forEach(o=>o.destroy()),wl.delete(i)})),r.loaders.has(e)||(r.loaders.add(e),r.refs.push(ll(e,{environmentInjector:this._environmentInjector})))}static \u0275fac=function(i){return new(i||t)};static \u0275prov=R({token:t,factory:t.\u0275fac})}return t})();var va=(()=>{class t{static \u0275fac=function(i){return new(i||t)};static \u0275cmp=Q({type:t,selectors:[["ng-component"]],exportAs:["cdkVisuallyHidden"],decls:0,vars:0,template:function(i,r){},styles:[`.cdk-visually-hidden {
  border: 0;
  clip: rect(0 0 0 0);
  height: 1px;
  margin: -1px;
  overflow: hidden;
  padding: 0;
  position: absolute;
  width: 1px;
  white-space: nowrap;
  outline: 0;
  -webkit-appearance: none;
  -moz-appearance: none;
  left: 0;
}
[dir=rtl] .cdk-visually-hidden {
  left: auto;
  right: 0;
}
`],encapsulation:2})}return t})(),Cl;function lk(){if(Cl===void 0&&(Cl=null,typeof window<"u")){let t=window;if(t.trustedTypes!==void 0)try{Cl=t.trustedTypes.createPolicy("angular#components",{createHTML:n=>n})}catch(n){console.error(n)}}return Cl}function qi(t){return lk()?.createHTML(t)||t}function uC(t,n,e){let i=e.sanitize(He.HTML,n);t.innerHTML=qi(i||"")}function zr(t){return Array.isArray(t)?t:[t]}var mC=new Set,Yi,Ur=(()=>{class t{_platform=m(pe);_nonce=m(Zn,{optional:!0});_matchMedia;constructor(){this._matchMedia=this._platform.isBrowser&&window.matchMedia?window.matchMedia.bind(window):uk}matchMedia(e){return(this._platform.WEBKIT||this._platform.BLINK)&&dk(e,this._nonce),this._matchMedia(e)}static \u0275fac=function(i){return new(i||t)};static \u0275prov=R({token:t,factory:t.\u0275fac})}return t})();function dk(t,n){if(!mC.has(t))try{Yi||(Yi=document.createElement("style"),n&&Yi.setAttribute("nonce",n),Yi.setAttribute("type","text/css"),document.head.appendChild(Yi)),Yi.sheet&&(Yi.sheet.insertRule(`@media ${t.replace(/[{}]/g,"")} {body{ }}`,0),mC.add(t))}catch(e){console.error(e)}}function uk(t){return{matches:t==="all"||t==="",media:t,addListener:()=>{},removeListener:()=>{}}}var ya=(()=>{class t{_mediaMatcher=m(Ur);_zone=m(k);_queries=new Map;_destroySubject=new x;ngOnDestroy(){this._destroySubject.next(),this._destroySubject.complete()}isMatched(e){return pC(zr(e)).some(r=>this._registerQuery(r).mql.matches)}observe(e){let r=pC(zr(e)).map(a=>this._registerQuery(a).observable),o=Fd(r);return o=ar(o.pipe(fo(1)),o.pipe(vo(1),po(0))),o.pipe(fe(a=>{let s={matches:!1,breakpoints:{}};return a.forEach(({matches:c,query:l})=>{s.matches=s.matches||c,s.breakpoints[l]=c}),s}))}_registerQuery(e){if(this._queries.has(e))return this._queries.get(e);let i=this._mediaMatcher.matchMedia(e),o={observable:new $(a=>{let s=c=>this._zone.run(()=>a.next(c));return i.addListener(s),()=>{i.removeListener(s)}}).pipe(Yt(i),fe(({matches:a})=>({query:e,matches:a})),ve(this._destroySubject)),mql:i};return this._queries.set(e,o),o}static \u0275fac=function(i){return new(i||t)};static \u0275prov=R({token:t,factory:t.\u0275fac})}return t})();function pC(t){return t.map(n=>n.split(",")).reduce((n,e)=>n.concat(e)).map(n=>n.trim())}var mk=(()=>{class t{create(e){return typeof MutationObserver>"u"?null:new MutationObserver(e)}static \u0275fac=function(i){return new(i||t)};static \u0275prov=R({token:t,factory:t.\u0275fac})}return t})();var xl=(()=>{class t{static \u0275fac=function(i){return new(i||t)};static \u0275mod=X({type:t});static \u0275inj=K({providers:[mk]})}return t})();var gC=new g("liveAnnouncerElement",{providedIn:"root",factory:()=>null}),vC=new g("LIVE_ANNOUNCER_DEFAULT_OPTIONS"),pk=0,xf=(()=>{class t{_ngZone=m(k);_defaultOptions=m(vC,{optional:!0});_liveElement;_document=m(D);_sanitizer=m(ma);_previousTimeout;_currentPromise;_currentResolve;constructor(){let e=m(gC,{optional:!0});this._liveElement=e||this._createLiveElement()}announce(e,...i){let r=this._defaultOptions,o,a;return i.length===1&&typeof i[0]=="number"?a=i[0]:[o,a]=i,this.clear(),clearTimeout(this._previousTimeout),o||(o=r&&r.politeness?r.politeness:"polite"),a==null&&r&&(a=r.duration),this._liveElement.setAttribute("aria-live",o),this._liveElement.id&&this._exposeAnnouncerToModals(this._liveElement.id),this._ngZone.runOutsideAngular(()=>(this._currentPromise||(this._currentPromise=new Promise(s=>this._currentResolve=s)),clearTimeout(this._previousTimeout),this._previousTimeout=setTimeout(()=>{!e||typeof e=="string"?this._liveElement.textContent=e:uC(this._liveElement,e,this._sanitizer),typeof a=="number"&&(this._previousTimeout=setTimeout(()=>this.clear(),a)),this._currentResolve?.(),this._currentPromise=this._currentResolve=void 0},100),this._currentPromise))}clear(){this._liveElement&&(this._liveElement.textContent="")}ngOnDestroy(){clearTimeout(this._previousTimeout),this._liveElement?.remove(),this._liveElement=null,this._currentResolve?.(),this._currentPromise=this._currentResolve=void 0}_createLiveElement(){let e="cdk-live-announcer-element",i=this._document.getElementsByClassName(e),r=this._document.createElement("div");for(let o=0;o<i.length;o++)i[o].remove();return r.classList.add(e),r.classList.add("cdk-visually-hidden"),r.setAttribute("aria-atomic","true"),r.setAttribute("aria-live","polite"),r.id=`cdk-live-announcer-${pk++}`,this._document.body.appendChild(r),r}_exposeAnnouncerToModals(e){let i=this._document.querySelectorAll('body > .cdk-overlay-container [aria-modal="true"]');for(let r=0;r<i.length;r++){let o=i[r],a=o.getAttribute("aria-owns");a?a.indexOf(e)===-1&&o.setAttribute("aria-owns",a+" "+e):o.setAttribute("aria-owns",e)}}static \u0275fac=function(i){return new(i||t)};static \u0275prov=R({token:t,factory:t.\u0275fac})}return t})();var oi=(function(t){return t[t.NONE=0]="NONE",t[t.BLACK_ON_WHITE=1]="BLACK_ON_WHITE",t[t.WHITE_ON_BLACK=2]="WHITE_ON_BLACK",t})(oi||{}),fC="cdk-high-contrast-black-on-white",hC="cdk-high-contrast-white-on-black",Cf="cdk-high-contrast-active",yC=(()=>{class t{_platform=m(pe);_hasCheckedHighContrastMode=!1;_document=m(D);_breakpointSubscription;constructor(){this._breakpointSubscription=m(ya).observe("(forced-colors: active)").subscribe(()=>{this._hasCheckedHighContrastMode&&(this._hasCheckedHighContrastMode=!1,this._applyBodyHighContrastModeCssClasses())})}getHighContrastMode(){if(!this._platform.isBrowser)return oi.NONE;let e=this._document.createElement("div");e.style.backgroundColor="rgb(1,2,3)",e.style.position="absolute",this._document.body.appendChild(e);let i=this._document.defaultView||window,r=i&&i.getComputedStyle?i.getComputedStyle(e):null,o=(r&&r.backgroundColor||"").replace(/ /g,"");switch(e.remove(),o){case"rgb(0,0,0)":case"rgb(45,50,54)":case"rgb(32,32,32)":return oi.WHITE_ON_BLACK;case"rgb(255,255,255)":case"rgb(255,250,239)":return oi.BLACK_ON_WHITE}return oi.NONE}ngOnDestroy(){this._breakpointSubscription.unsubscribe()}_applyBodyHighContrastModeCssClasses(){if(!this._hasCheckedHighContrastMode&&this._platform.isBrowser&&this._document.body){let e=this._document.body.classList;e.remove(Cf,fC,hC),this._hasCheckedHighContrastMode=!0;let i=this.getHighContrastMode();i===oi.BLACK_ON_WHITE?e.add(Cf,fC):i===oi.WHITE_ON_BLACK&&e.add(Cf,hC)}}static \u0275fac=function(i){return new(i||t)};static \u0275prov=R({token:t,factory:t.\u0275fac})}return t})(),Ef=(()=>{class t{constructor(){m(yC)._applyBodyHighContrastModeCssClasses()}static \u0275fac=function(i){return new(i||t)};static \u0275mod=X({type:t});static \u0275inj=K({imports:[xl]})}return t})();var fk=200,El=class{_letterKeyStream=new x;_items=[];_selectedItemIndex=-1;_pressedLetters=[];_skipPredicateFn;_selectedItem=new x;selectedItem=this._selectedItem;constructor(n,e){let i=typeof e?.debounceInterval=="number"?e.debounceInterval:fk;e?.skipPredicate&&(this._skipPredicateFn=e.skipPredicate),this.setItems(n),this._setupKeyHandler(i)}destroy(){this._pressedLetters=[],this._letterKeyStream.complete(),this._selectedItem.complete()}setCurrentSelectedItemIndex(n){this._selectedItemIndex=n}setItems(n){this._items=n}handleKey(n){let e=n.keyCode;n.key&&n.key.length===1?this._letterKeyStream.next(n.key.toLocaleUpperCase()):(e>=65&&e<=90||e>=48&&e<=57)&&this._letterKeyStream.next(String.fromCharCode(e))}isTyping(){return this._pressedLetters.length>0}reset(){this._pressedLetters=[]}_setupKeyHandler(n){this._letterKeyStream.pipe(bi(e=>this._pressedLetters.push(e)),po(n),st(()=>this._pressedLetters.length>0),fe(()=>this._pressedLetters.join("").toLocaleUpperCase())).subscribe(e=>{for(let i=1;i<this._items.length+1;i++){let r=(this._selectedItemIndex+i)%this._items.length,o=this._items[r];if(!this._skipPredicateFn?.(o)&&o.getLabel?.().toLocaleUpperCase().trim().indexOf(e)===0){this._selectedItem.next(o);break}}this._pressedLetters=[]})}};function Sl(t,...n){return n.length?n.some(e=>t[e]):t.altKey||t.shiftKey||t.ctrlKey||t.metaKey}var Dl=class{_items;_activeItemIndex=be(-1);_activeItem=be(null);_wrap=!1;_typeaheadSubscription=ge.EMPTY;_itemChangesSubscription;_vertical=!0;_horizontal=null;_allowedModifierKeys=[];_homeAndEnd=!1;_pageUpAndDown={enabled:!1,delta:10};_effectRef;_typeahead;_skipPredicateFn=n=>n.disabled;constructor(n,e){this._items=n,n instanceof Nn?this._itemChangesSubscription=n.changes.subscribe(i=>this._itemsChanged(i.toArray())):Dt(n)&&(this._effectRef=Vt(()=>this._itemsChanged(n()),{injector:e}))}tabOut=new x;change=new x;skipPredicate(n){return this._skipPredicateFn=n,this}withWrap(n=!0){return this._wrap=n,this}withVerticalOrientation(n=!0){return this._vertical=n,this}withHorizontalOrientation(n){return this._horizontal=n,this}withAllowedModifierKeys(n){return this._allowedModifierKeys=n,this}withTypeAhead(n=200){this._typeaheadSubscription.unsubscribe();let e=this._getItemsArray();return this._typeahead=new El(e,{debounceInterval:typeof n=="number"?n:void 0,skipPredicate:i=>this._skipPredicateFn(i)}),this._typeaheadSubscription=this._typeahead.selectedItem.subscribe(i=>{this.setActiveItem(i)}),this}cancelTypeahead(){return this._typeahead?.reset(),this}withHomeAndEnd(n=!0){return this._homeAndEnd=n,this}withPageUpDown(n=!0,e=10){return this._pageUpAndDown={enabled:n,delta:e},this}setActiveItem(n){let e=this._activeItem();this.updateActiveItem(n),this._activeItem()!==e&&this.change.next(this._activeItemIndex())}onKeydown(n){let e=n.keyCode,r=["altKey","ctrlKey","metaKey","shiftKey"].every(o=>!n[o]||this._allowedModifierKeys.indexOf(o)>-1);switch(e){case 9:this.tabOut.next();return;case 40:if(this._vertical&&r){this.setNextItemActive();break}else return;case 38:if(this._vertical&&r){this.setPreviousItemActive();break}else return;case 39:if(this._horizontal&&r){this._horizontal==="rtl"?this.setPreviousItemActive():this.setNextItemActive();break}else return;case 37:if(this._horizontal&&r){this._horizontal==="rtl"?this.setNextItemActive():this.setPreviousItemActive();break}else return;case 36:if(this._homeAndEnd&&r){this.setFirstItemActive();break}else return;case 35:if(this._homeAndEnd&&r){this.setLastItemActive();break}else return;case 33:if(this._pageUpAndDown.enabled&&r){let o=this._activeItemIndex()-this._pageUpAndDown.delta;this._setActiveItemByIndex(o>0?o:0,1);break}else return;case 34:if(this._pageUpAndDown.enabled&&r){let o=this._activeItemIndex()+this._pageUpAndDown.delta,a=this._getItemsArray().length;this._setActiveItemByIndex(o<a?o:a-1,-1);break}else return;default:(r||Sl(n,"shiftKey"))&&this._typeahead?.handleKey(n);return}this._typeahead?.reset(),n.preventDefault()}get activeItemIndex(){return this._activeItemIndex()}get activeItem(){return this._activeItem()}isTyping(){return!!this._typeahead&&this._typeahead.isTyping()}setFirstItemActive(){this._setActiveItemByIndex(0,1)}setLastItemActive(){this._setActiveItemByIndex(this._getItemsArray().length-1,-1)}setNextItemActive(){this._activeItemIndex()<0?this.setFirstItemActive():this._setActiveItemByDelta(1)}setPreviousItemActive(){this._activeItemIndex()<0&&this._wrap?this.setLastItemActive():this._setActiveItemByDelta(-1)}updateActiveItem(n){let e=this._getItemsArray(),i=typeof n=="number"?n:e.indexOf(n),r=e[i];this._activeItem.set(r??null),this._activeItemIndex.set(i),this._typeahead?.setCurrentSelectedItemIndex(i)}destroy(){this._typeaheadSubscription.unsubscribe(),this._itemChangesSubscription?.unsubscribe(),this._effectRef?.destroy(),this._typeahead?.destroy(),this.tabOut.complete(),this.change.complete()}_setActiveItemByDelta(n){this._wrap?this._setActiveInWrapMode(n):this._setActiveInDefaultMode(n)}_setActiveInWrapMode(n){let e=this._getItemsArray();for(let i=1;i<=e.length;i++){let r=(this._activeItemIndex()+n*i+e.length)%e.length,o=e[r];if(!this._skipPredicateFn(o)){this.setActiveItem(r);return}}}_setActiveInDefaultMode(n){this._setActiveItemByIndex(this._activeItemIndex()+n,n)}_setActiveItemByIndex(n,e){let i=this._getItemsArray();if(i[n]){for(;this._skipPredicateFn(i[n]);)if(n+=e,!i[n])return;this.setActiveItem(n)}}_getItemsArray(){return Dt(this._items)?this._items():this._items instanceof Nn?this._items.toArray():this._items}_itemsChanged(n){this._typeahead?.setItems(n);let e=this._activeItem();if(e){let i=n.indexOf(e);i>-1&&i!==this._activeItemIndex()&&(this._activeItemIndex.set(i),this._typeahead?.setCurrentSelectedItemIndex(i))}}};var ba=class extends Dl{_origin="program";setFocusOrigin(n){return this._origin=n,this}setActiveItem(n){super.setActiveItem(n),this.activeItem&&this.activeItem.focus(this._origin)}};var bC=new Map,_t=class t{_appId=m(lt);static _infix=`a${Math.floor(Math.random()*1e5).toString()}`;getId(n,e=!1){this._appId!=="ng"&&(n+=this._appId);let i=bC.get(n);return i===void 0?i=0:i++,bC.set(n,i),`${n}${e?t._infix+"-":""}${i}`}static \u0275fac=function(e){return new(e||t)};static \u0275prov=R({token:t,factory:t.\u0275fac})};var wC=" ";function gk(t,n,e){let i=Ml(t,n);e=e.trim(),!i.some(r=>r.trim()===e)&&(i.push(e),t.setAttribute(n,i.join(wC)))}function vk(t,n,e){let i=Ml(t,n);e=e.trim();let r=i.filter(o=>o!==e);r.length?t.setAttribute(n,r.join(wC)):t.removeAttribute(n)}function Ml(t,n){return t.getAttribute(n)?.match(/\S+/g)??[]}var CC="cdk-describedby-message",Il="cdk-describedby-host",Df=0,xC=(()=>{class t{_platform=m(pe);_document=m(D);_messageRegistry=new Map;_messagesContainer=null;_id=`${Df++}`;constructor(){m(mt).load(va),this._id=m(lt)+"-"+Df++}describe(e,i,r){if(!this._canBeDescribed(e,i))return;let o=Sf(i,r);typeof i!="string"?(_C(i,this._id),this._messageRegistry.set(o,{messageElement:i,referenceCount:0})):this._messageRegistry.has(o)||this._createMessageElement(i,r),this._isElementDescribedByMessage(e,o)||this._addMessageReference(e,o)}removeDescription(e,i,r){if(!i||!this._isElementNode(e))return;let o=Sf(i,r);if(this._isElementDescribedByMessage(e,o)&&this._removeMessageReference(e,o),typeof i=="string"){let a=this._messageRegistry.get(o);a&&a.referenceCount===0&&this._deleteMessageElement(o)}this._messagesContainer?.childNodes.length===0&&(this._messagesContainer.remove(),this._messagesContainer=null)}ngOnDestroy(){let e=this._document.querySelectorAll(`[${Il}="${this._id}"]`);for(let i=0;i<e.length;i++)this._removeCdkDescribedByReferenceIds(e[i]),e[i].removeAttribute(Il);this._messagesContainer?.remove(),this._messagesContainer=null,this._messageRegistry.clear()}_createMessageElement(e,i){let r=this._document.createElement("div");_C(r,this._id),r.textContent=e,i&&r.setAttribute("role",i),this._createMessagesContainer(),this._messagesContainer.appendChild(r),this._messageRegistry.set(Sf(e,i),{messageElement:r,referenceCount:0})}_deleteMessageElement(e){this._messageRegistry.get(e)?.messageElement?.remove(),this._messageRegistry.delete(e)}_createMessagesContainer(){if(this._messagesContainer)return;let e="cdk-describedby-message-container",i=this._document.querySelectorAll(`.${e}[platform="server"]`);for(let o=0;o<i.length;o++)i[o].remove();let r=this._document.createElement("div");r.style.visibility="hidden",r.classList.add(e),r.classList.add("cdk-visually-hidden"),this._platform.isBrowser||r.setAttribute("platform","server"),this._document.body.appendChild(r),this._messagesContainer=r}_removeCdkDescribedByReferenceIds(e){let i=Ml(e,"aria-describedby").filter(r=>r.indexOf(CC)!=0);e.setAttribute("aria-describedby",i.join(" "))}_addMessageReference(e,i){let r=this._messageRegistry.get(i);gk(e,"aria-describedby",r.messageElement.id),e.setAttribute(Il,this._id),r.referenceCount++}_removeMessageReference(e,i){let r=this._messageRegistry.get(i);r.referenceCount--,vk(e,"aria-describedby",r.messageElement.id),e.removeAttribute(Il)}_isElementDescribedByMessage(e,i){let r=Ml(e,"aria-describedby"),o=this._messageRegistry.get(i),a=o&&o.messageElement.id;return!!a&&r.indexOf(a)!=-1}_canBeDescribed(e,i){if(!this._isElementNode(e))return!1;if(i&&typeof i=="object")return!0;let r=i==null?"":`${i}`.trim(),o=e.getAttribute("aria-label");return r?!o||o.trim()!==r:!1}_isElementNode(e){return e.nodeType===this._document.ELEMENT_NODE}static \u0275fac=function(i){return new(i||t)};static \u0275prov=R({token:t,factory:t.\u0275fac})}return t})();function Sf(t,n){return typeof t=="string"?`${n||""}/${t}`:t}function _C(t,n){t.id||(t.id=`${CC}-${n}-${Df++}`)}var Ki;function EC(){if(Ki==null){if(typeof document!="object"||!document||typeof Element!="function"||!Element)return Ki=!1,Ki;if(document.documentElement?.style&&"scrollBehavior"in document.documentElement.style)Ki=!0;else{let t=Element.prototype.scrollTo;t?Ki=!/\{\s*\[native code\]\s*\}/.test(t.toString()):Ki=!1}}return Ki}function If(){return typeof __karma__<"u"&&!!__karma__||typeof jasmine<"u"&&!!jasmine||typeof jest<"u"&&!!jest||typeof Mocha<"u"&&!!Mocha}var $r,SC=["color","button","checkbox","date","datetime-local","email","file","hidden","image","month","number","password","radio","range","reset","search","submit","tel","text","time","url","week"];function Mf(){if($r)return $r;if(typeof document!="object"||!document)return $r=new Set(SC),$r;let t=document.createElement("input");return $r=new Set(SC.filter(n=>(t.setAttribute("type",n),t.type===n))),$r}var DC={XSmall:"(max-width: 599.98px)",Small:"(min-width: 600px) and (max-width: 959.98px)",Medium:"(min-width: 960px) and (max-width: 1279.98px)",Large:"(min-width: 1280px) and (max-width: 1919.98px)",XLarge:"(min-width: 1920px)",Handset:"(max-width: 599.98px) and (orientation: portrait), (max-width: 959.98px) and (orientation: landscape)",Tablet:"(min-width: 600px) and (max-width: 839.98px) and (orientation: portrait), (min-width: 960px) and (max-width: 1279.98px) and (orientation: landscape)",Web:"(min-width: 840px) and (orientation: portrait), (min-width: 1280px) and (orientation: landscape)",HandsetPortrait:"(max-width: 599.98px) and (orientation: portrait)",TabletPortrait:"(min-width: 600px) and (max-width: 839.98px) and (orientation: portrait)",WebPortrait:"(min-width: 840px) and (orientation: portrait)",HandsetLandscape:"(max-width: 959.98px) and (orientation: landscape)",TabletLandscape:"(min-width: 960px) and (max-width: 1279.98px) and (orientation: landscape)",WebLandscape:"(min-width: 1280px) and (orientation: landscape)"};var yk=new g("MATERIAL_ANIMATIONS"),IC=null;function bk(){return m(yk,{optional:!0})?.animationsDisabled||m(Oo,{optional:!0})==="NoopAnimations"?"di-disabled":(IC??=m(Ur).matchMedia("(prefers-reduced-motion)").matches,IC?"reduced-motion":"enabled")}function wt(){return bk()!=="enabled"}function ke(t){return t==null?"":typeof t=="string"?t:`${t}px`}function Fn(t){return t!=null&&`${t}`!="false"}var Gt=(function(t){return t[t.FADING_IN=0]="FADING_IN",t[t.VISIBLE=1]="VISIBLE",t[t.FADING_OUT=2]="FADING_OUT",t[t.HIDDEN=3]="HIDDEN",t})(Gt||{}),Nf=class{_renderer;element;config;_animationForciblyDisabledThroughCss;state=Gt.HIDDEN;constructor(n,e,i,r=!1){this._renderer=n,this.element=e,this.config=i,this._animationForciblyDisabledThroughCss=r}fadeOut(){this._renderer.fadeOutRipple(this)}},MC=Br({passive:!0,capture:!0}),Tf=class{_events=new Map;addHandler(n,e,i,r){let o=this._events.get(e);if(o){let a=o.get(i);a?a.add(r):o.set(i,new Set([r]))}else this._events.set(e,new Map([[i,new Set([r])]])),n.runOutsideAngular(()=>{document.addEventListener(e,this._delegateEventHandler,MC)})}removeHandler(n,e,i){let r=this._events.get(n);if(!r)return;let o=r.get(e);o&&(o.delete(i),o.size===0&&r.delete(e),r.size===0&&(this._events.delete(n),document.removeEventListener(n,this._delegateEventHandler,MC)))}_delegateEventHandler=n=>{let e=bt(n);e&&this._events.get(n.type)?.forEach((i,r)=>{(r===e||r.contains(e))&&i.forEach(o=>o.handleEvent(n))})}},_a={enterDuration:225,exitDuration:150},_k=800,NC=Br({passive:!0,capture:!0}),TC=["mousedown","touchstart"],AC=["mouseup","mouseleave","touchend","touchcancel"],wk=(()=>{class t{static \u0275fac=function(i){return new(i||t)};static \u0275cmp=Q({type:t,selectors:[["ng-component"]],hostAttrs:["mat-ripple-style-loader",""],decls:0,vars:0,template:function(i,r){},styles:[`.mat-ripple {
  overflow: hidden;
  position: relative;
}
.mat-ripple:not(:empty) {
  transform: translateZ(0);
}

.mat-ripple.mat-ripple-unbounded {
  overflow: visible;
}

.mat-ripple-element {
  position: absolute;
  border-radius: 50%;
  pointer-events: none;
  transition: opacity, transform 0ms cubic-bezier(0, 0, 0.2, 1);
  transform: scale3d(0, 0, 0);
  background-color: var(--%NS%mat-ripple-color, color-mix(in srgb, var(--%NS%mat-sys-on-surface) 10%, transparent));
}
@media (forced-colors: active) {
  .mat-ripple-element {
    display: none;
  }
}
.cdk-drag-preview .mat-ripple-element, .cdk-drag-placeholder .mat-ripple-element {
  display: none;
}
`],encapsulation:2})}return t})(),Nl=class t{_target;_ngZone;_platform;_containerElement;_triggerElement=null;_isPointerDown=!1;_activeRipples=new Map;_mostRecentTransientRipple=null;_lastTouchStartEvent;_pointerUpEventsRegistered=!1;_containerRect=null;static _eventManager=new Tf;constructor(n,e,i,r,o){this._target=n,this._ngZone=e,this._platform=r,r.isBrowser&&(this._containerElement=Tt(i)),o&&o.get(mt).load(wk)}fadeInRipple(n,e,i={}){let r=this._containerRect=this._containerRect||this._containerElement.getBoundingClientRect(),o=E(E({},_a),i.animation);i.centered&&(n=r.left+r.width/2,e=r.top+r.height/2);let a=i.radius||Ck(n,e,r),s=n-r.left,c=e-r.top,l=o.enterDuration,d=document.createElement("div");d.classList.add("mat-ripple-element"),d.style.left=`${s-a}px`,d.style.top=`${c-a}px`,d.style.height=`${a*2}px`,d.style.width=`${a*2}px`,i.color!=null&&(d.style.backgroundColor=i.color),d.style.transitionDuration=`${l}ms`,this._containerElement.appendChild(d);let u=window.getComputedStyle(d),f=u.transitionProperty,p=u.transitionDuration,h=f==="none"||p==="0s"||p==="0s, 0s"||r.width===0&&r.height===0,y=new Nf(this,d,i,h);d.style.transform="scale3d(1, 1, 1)",y.state=Gt.FADING_IN,i.persistent||(this._mostRecentTransientRipple=y);let b=null;return!h&&(l||o.exitDuration)&&this._ngZone.runOutsideAngular(()=>{let N=()=>{b&&(b.fallbackTimer=null),clearTimeout(Le),this._finishRippleTransition(y)},T=()=>this._destroyRipple(y),Le=setTimeout(T,l+100);d.addEventListener("transitionend",N),d.addEventListener("transitioncancel",T),b={onTransitionEnd:N,onTransitionCancel:T,fallbackTimer:Le}}),this._activeRipples.set(y,b),(h||!l)&&this._finishRippleTransition(y),y}fadeOutRipple(n){if(n.state===Gt.FADING_OUT||n.state===Gt.HIDDEN)return;let e=n.element,i=E(E({},_a),n.config.animation);e.style.transitionDuration=`${i.exitDuration}ms`,e.style.opacity="0",n.state=Gt.FADING_OUT,(n._animationForciblyDisabledThroughCss||!i.exitDuration)&&this._finishRippleTransition(n)}fadeOutAll(){this._getActiveRipples().forEach(n=>n.fadeOut())}fadeOutAllNonPersistent(){this._getActiveRipples().forEach(n=>{n.config.persistent||n.fadeOut()})}setupTriggerEvents(n){let e=Tt(n);!this._platform.isBrowser||!e||e===this._triggerElement||(this._removeTriggerEvents(),this._triggerElement=e,TC.forEach(i=>{t._eventManager.addHandler(this._ngZone,i,e,this)}))}handleEvent(n){n.type==="mousedown"?this._onMousedown(n):n.type==="touchstart"?this._onTouchStart(n):this._onPointerUp(),this._pointerUpEventsRegistered||(this._ngZone.runOutsideAngular(()=>{AC.forEach(e=>{this._triggerElement.addEventListener(e,this,NC)})}),this._pointerUpEventsRegistered=!0)}_finishRippleTransition(n){n.state===Gt.FADING_IN?this._startFadeOutTransition(n):n.state===Gt.FADING_OUT&&this._destroyRipple(n)}_startFadeOutTransition(n){let e=n===this._mostRecentTransientRipple,{persistent:i}=n.config;n.state=Gt.VISIBLE,!i&&(!e||!this._isPointerDown)&&n.fadeOut()}_destroyRipple(n){let e=this._activeRipples.get(n)??null;this._activeRipples.delete(n),this._activeRipples.size||(this._containerRect=null),n===this._mostRecentTransientRipple&&(this._mostRecentTransientRipple=null),n.state=Gt.HIDDEN,e!==null&&(n.element.removeEventListener("transitionend",e.onTransitionEnd),n.element.removeEventListener("transitioncancel",e.onTransitionCancel),e.fallbackTimer!==null&&clearTimeout(e.fallbackTimer)),n.element.remove()}_onMousedown(n){let e=pa(n),i=this._lastTouchStartEvent&&Date.now()<this._lastTouchStartEvent+_k;!this._target.rippleDisabled&&!e&&!i&&(this._isPointerDown=!0,this.fadeInRipple(n.clientX,n.clientY,this._target.rippleConfig))}_onTouchStart(n){if(!this._target.rippleDisabled&&!fa(n)){this._lastTouchStartEvent=Date.now(),this._isPointerDown=!0;let e=n.changedTouches;if(e)for(let i=0;i<e.length;i++)this.fadeInRipple(e[i].clientX,e[i].clientY,this._target.rippleConfig)}}_onPointerUp(){this._isPointerDown&&(this._isPointerDown=!1,this._getActiveRipples().forEach(n=>{let e=n.state===Gt.VISIBLE||n.config.terminateOnPointerUp&&n.state===Gt.FADING_IN;!n.config.persistent&&e&&n.fadeOut()}))}_getActiveRipples(){return Array.from(this._activeRipples.keys())}_removeTriggerEvents(){let n=this._triggerElement;n&&(TC.forEach(e=>t._eventManager.removeHandler(e,n,this)),this._pointerUpEventsRegistered&&(AC.forEach(e=>n.removeEventListener(e,this,NC)),this._pointerUpEventsRegistered=!1))}};function Ck(t,n,e){let i=Math.max(Math.abs(t-e.left),Math.abs(t-e.right)),r=Math.max(Math.abs(n-e.top),Math.abs(n-e.bottom));return Math.sqrt(i*i+r*r)}var Tl=new g("mat-ripple-global-options");var xk={capture:!0},Ek=["focus","mousedown","mouseenter","touchstart"],Af="mat-ripple-loader-uninitialized",kf="mat-ripple-loader-class-name",kC="mat-ripple-loader-centered",Al="mat-ripple-loader-disabled",kl=(()=>{class t{_document=m(D);_animationsDisabled=wt();_globalRippleOptions=m(Tl,{optional:!0});_platform=m(pe);_ngZone=m(k);_injector=m(B);_eventCleanups;_hosts=new Map;constructor(){let e=m(Pe).createRenderer(null,null);this._eventCleanups=this._ngZone.runOutsideAngular(()=>Ek.map(i=>e.listen(this._document,i,this._onInteraction,xk)))}ngOnDestroy(){let e=this._hosts.keys();for(let i of e)this.destroyRipple(i);this._eventCleanups.forEach(i=>i())}configureRipple(e,i){e.setAttribute(Af,this._globalRippleOptions?.namespace??""),(i.className||!e.hasAttribute(kf))&&e.setAttribute(kf,i.className||""),i.centered&&e.setAttribute(kC,""),i.disabled&&e.setAttribute(Al,"")}setDisabled(e,i){let r=this._hosts.get(e);if(r){let o=i||this._isGloballyDisabled();r.target.rippleDisabled=o,!o&&!r.hasSetUpEvents&&(r.hasSetUpEvents=!0,r.renderer.setupTriggerEvents(e))}else i?e.setAttribute(Al,""):e.removeAttribute(Al)}_onInteraction=e=>{let i=bt(e);if(i instanceof HTMLElement){let r=i.closest(`[${Af}="${this._globalRippleOptions?.namespace??""}"]`);r&&this._createRipple(r)}};_createRipple(e){if(!this._document||this._hosts.has(e))return;e.querySelector(".mat-ripple")?.remove();let i=this._document.createElement("span");i.classList.add("mat-ripple",e.getAttribute(kf)),e.append(i);let r=this._globalRippleOptions,o=this._animationsDisabled?0:r?.animation?.enterDuration??_a.enterDuration,a=this._animationsDisabled?0:r?.animation?.exitDuration??_a.exitDuration,s={rippleDisabled:this._isGloballyDisabled()||e.hasAttribute(Al),rippleConfig:{centered:e.hasAttribute(kC),terminateOnPointerUp:r?.terminateOnPointerUp,animation:{enterDuration:o,exitDuration:a}}},c=new Nl(s,this._ngZone,i,this._platform,this._injector),l=!s.rippleDisabled;l&&c.setupTriggerEvents(e),this._hosts.set(e,{target:s,renderer:c,hasSetUpEvents:l}),e.removeAttribute(Af)}_isGloballyDisabled(){return this._animationsDisabled||!!this._globalRippleOptions?.disabled}destroyRipple(e){let i=this._hosts.get(e);i&&(i.renderer._removeTriggerEvents(),this._hosts.delete(e))}static \u0275fac=function(i){return new(i||t)};static \u0275prov=R({token:t,factory:t.\u0275fac})}return t})();var wa=(()=>{class t{static \u0275fac=function(i){return new(i||t)};static \u0275cmp=Q({type:t,selectors:[["structural-styles"]],decls:0,vars:0,template:function(i,r){},styles:[`.mat-focus-indicator {
  position: relative;
}
.mat-focus-indicator::before {
  top: 0;
  left: 0;
  right: 0;
  bottom: 0;
  position: absolute;
  box-sizing: border-box;
  pointer-events: none;
  display: var(--%NS%mat-focus-indicator-display, none);
  border-width: var(--%NS%mat-focus-indicator-border-width, 3px);
  border-style: var(--%NS%mat-focus-indicator-border-style, solid);
  border-color: var(--%NS%mat-focus-indicator-border-color, transparent);
  border-radius: var(--%NS%mat-focus-indicator-border-radius, 4px);
}
.mat-focus-indicator:focus-visible::before {
  content: "";
}

@media (forced-colors: active) {
  html {
    --%NS%mat-focus-indicator-display: block;
    --%NS%mat-focus-indicator-fallback-border-style: none;
  }
}
`],encapsulation:2})}return t})();var Sk=new g("MAT_BUTTON_CONFIG");function RC(t){return t==null?void 0:ra(t)}var Rf=(()=>{class t{_elementRef=m(H);_ngZone=m(k);_animationsDisabled=wt();_config=m(Sk,{optional:!0});_focusMonitor=m(Wi);_cleanupClick;_renderer=m(Ae);_rippleLoader=m(kl);_isAnchor;_isFab=!1;color;get disableRipple(){return this._disableRipple}set disableRipple(e){this._disableRipple=e,this._updateRippleDisabled()}_disableRipple=!1;get disabled(){return this._disabled}set disabled(e){this._disabled=e,this._updateRippleDisabled()}_disabled=!1;ariaDisabled;disabledInteractive;tabIndex;set _tabindex(e){this.tabIndex=e}showProgress=na(!1,{transform:he});constructor(){m(mt).load(wa);let e=this._elementRef.nativeElement;this._isAnchor=e.tagName==="A",this.disabledInteractive=this._config?.disabledInteractive??!1,this.color=this._config?.color??null,this._rippleLoader?.configureRipple(e,{className:"mat-mdc-button-ripple"})}ngAfterViewInit(){this._focusMonitor.monitor(this._elementRef,!0),this._isAnchor&&this._setupAsAnchor()}ngOnDestroy(){this._cleanupClick?.(),this._focusMonitor.stopMonitoring(this._elementRef),this._rippleLoader?.destroyRipple(this._elementRef.nativeElement)}focus(e="program",i){e?this._focusMonitor.focusVia(this._elementRef.nativeElement,e,i):this._elementRef.nativeElement.focus(i)}_getAriaDisabled(){return this.ariaDisabled!=null?this.ariaDisabled:this._isAnchor?this.disabled||null:this.disabled&&this.disabledInteractive?!0:null}_getDisabledAttribute(){return this.disabledInteractive||!this.disabled?null:!0}_updateRippleDisabled(){this._rippleLoader?.setDisabled(this._elementRef.nativeElement,this.disableRipple||this.disabled)}_getTabIndex(){return this._isAnchor?this.disabled&&!this.disabledInteractive?-1:this.tabIndex:this.tabIndex}_setupAsAnchor(){this._cleanupClick=this._ngZone.runOutsideAngular(()=>this._renderer.listen(this._elementRef.nativeElement,"click",e=>{this.disabled&&(e.preventDefault(),e.stopImmediatePropagation())}))}static \u0275fac=function(i){return new(i||t)};static \u0275dir=L({type:t,hostAttrs:[1,"mat-mdc-button-base"],hostVars:15,hostBindings:function(i,r){i&2&&(we("disabled",r._getDisabledAttribute())("aria-disabled",r._getAriaDisabled())("tabindex",r._getTabIndex()),Rn(r.color?"mat-"+r.color:""),ae("mat-mdc-button-progress-indicator-shown",r.showProgress())("mat-mdc-button-disabled",r.disabled)("mat-mdc-button-disabled-interactive",r.disabledInteractive)("mat-unthemed",!r.color)("_mat-animation-noopable",r._animationsDisabled))},inputs:{color:"color",disableRipple:[2,"disableRipple","disableRipple",he],disabled:[2,"disabled","disabled",he],ariaDisabled:[2,"aria-disabled","ariaDisabled",he],disabledInteractive:[2,"disabledInteractive","disabledInteractive",he],tabIndex:[2,"tabIndex","tabIndex",RC],_tabindex:[2,"tabindex","_tabindex",RC],showProgress:[1,"showProgress"]}})}return t})(),Ca=(()=>{class t extends Rf{constructor(){super(),this._rippleLoader.configureRipple(this._elementRef.nativeElement,{centered:!0})}static \u0275fac=function(i){return new(i||t)};static \u0275cmp=(function(){let e=["*",[["","progressIndicator",""]]],i=["*","[progressIndicator]"];function r(o,a){o&1&&(Ze(0,"div",1),re(1,1),nt())}return Q({type:t,selectors:[["button","mat-icon-button",""],["a","mat-icon-button",""],["button","matIconButton",""],["a","matIconButton",""]],hostAttrs:[1,"mdc-icon-button","mat-mdc-icon-button"],exportAs:["matButton","matAnchor"],features:[Ie],ngContentSelectors:i,decls:5,vars:1,consts:[[1,"mat-mdc-button-persistent-ripple","mdc-icon-button__ripple"],[1,"mat-mdc-button-progress-indicator-container"],[1,"mat-focus-indicator"],[1,"mat-mdc-button-touch-target"]],template:function(a,s){a&1&&(Xe(e),zt(0,"span",0),re(1),le(2,r,2,0,"div",1),zt(3,"span",2)(4,"span",3)),a&2&&(A(2),de(s.showProgress()?2:-1))},styles:[`.mat-mdc-icon-button {
  -webkit-user-select: none;
  user-select: none;
  display: inline-block;
  position: relative;
  box-sizing: border-box;
  border: none;
  outline: none;
  background-color: transparent;
  fill: currentColor;
  text-decoration: none;
  cursor: pointer;
  z-index: 0;
  overflow: visible;
  border-radius: var(--%NS%mat-icon-button-container-shape, var(--%NS%mat-sys-corner-full, 50%));
  flex-shrink: 0;
  text-align: center;
  width: var(--%NS%mat-icon-button-state-layer-size, 40px);
  height: var(--%NS%mat-icon-button-state-layer-size, 40px);
  padding: calc(calc(var(--%NS%mat-icon-button-state-layer-size, 40px) - var(--%NS%mat-icon-button-icon-size, 24px)) / 2);
  font-size: var(--%NS%mat-icon-button-icon-size, 24px);
  color: var(--%NS%mat-icon-button-icon-color, var(--%NS%mat-sys-on-surface-variant));
  -webkit-tap-highlight-color: transparent;
}
.mat-mdc-icon-button .mat-mdc-button-ripple,
.mat-mdc-icon-button .mat-mdc-button-persistent-ripple,
.mat-mdc-icon-button .mat-mdc-button-persistent-ripple::before {
  top: 0;
  left: 0;
  right: 0;
  bottom: 0;
  position: absolute;
  pointer-events: none;
  border-radius: inherit;
}
.mat-mdc-icon-button .mat-mdc-button-ripple {
  overflow: hidden;
}
.mat-mdc-icon-button .mat-mdc-button-persistent-ripple::before {
  content: "";
  opacity: 0;
}
.mat-mdc-icon-button .mdc-button__label,
.mat-mdc-icon-button .mat-icon {
  z-index: 1;
  position: relative;
}
.mat-mdc-icon-button .mat-focus-indicator {
  top: 0;
  left: 0;
  right: 0;
  bottom: 0;
  position: absolute;
  border-radius: inherit;
}
.mat-mdc-icon-button:focus-visible > .mat-focus-indicator::before {
  content: "";
  border-radius: inherit;
}
.mat-mdc-icon-button .mat-ripple-element {
  background-color: var(--%NS%mat-icon-button-ripple-color, color-mix(in srgb, var(--%NS%mat-sys-on-surface-variant) calc(var(--%NS%mat-sys-pressed-state-layer-opacity) * 100%), transparent));
}
.mat-mdc-icon-button .mat-mdc-button-persistent-ripple::before {
  background-color: var(--%NS%mat-icon-button-state-layer-color, var(--%NS%mat-sys-on-surface-variant));
}
.mat-mdc-icon-button.mat-mdc-button-disabled .mat-mdc-button-persistent-ripple::before {
  background-color: var(--%NS%mat-icon-button-disabled-state-layer-color, var(--%NS%mat-sys-on-surface-variant));
}
.mat-mdc-icon-button:hover > .mat-mdc-button-persistent-ripple::before {
  opacity: var(--%NS%mat-icon-button-hover-state-layer-opacity, var(--%NS%mat-sys-hover-state-layer-opacity));
}
.mat-mdc-icon-button.cdk-program-focused > .mat-mdc-button-persistent-ripple::before, .mat-mdc-icon-button.cdk-keyboard-focused > .mat-mdc-button-persistent-ripple::before, .mat-mdc-icon-button.mat-mdc-button-disabled-interactive:focus > .mat-mdc-button-persistent-ripple::before {
  opacity: var(--%NS%mat-icon-button-focus-state-layer-opacity, var(--%NS%mat-sys-focus-state-layer-opacity));
}
.mat-mdc-icon-button:active > .mat-mdc-button-persistent-ripple::before {
  opacity: var(--%NS%mat-icon-button-pressed-state-layer-opacity, var(--%NS%mat-sys-pressed-state-layer-opacity));
}
.mat-mdc-icon-button .mat-mdc-button-touch-target {
  position: absolute;
  top: 50%;
  height: var(--%NS%mat-icon-button-touch-target-size, 48px);
  display: var(--%NS%mat-icon-button-touch-target-display, block);
  left: 50%;
  width: var(--%NS%mat-icon-button-touch-target-size, 48px);
  transform: translate(-50%, -50%);
}
.mat-mdc-icon-button._mat-animation-noopable {
  transition: none !important;
  animation: none !important;
}
.mat-mdc-icon-button[disabled], .mat-mdc-icon-button.mat-mdc-button-disabled {
  cursor: default;
  pointer-events: none;
  color: var(--%NS%mat-icon-button-disabled-icon-color, color-mix(in srgb, var(--%NS%mat-sys-on-surface) 38%, transparent));
}
.mat-mdc-icon-button.mat-mdc-button-disabled-interactive {
  pointer-events: auto;
}
.mat-mdc-icon-button img,
.mat-mdc-icon-button svg {
  width: var(--%NS%mat-icon-button-icon-size, 24px);
  height: var(--%NS%mat-icon-button-icon-size, 24px);
  vertical-align: baseline;
}
.mat-mdc-icon-button .mat-mdc-button-progress-indicator-container .mdc-circular-progress__determinate-circle-graphic {
  width: inherit;
  height: inherit;
}
.mat-mdc-icon-button .mat-mdc-button-progress-indicator-container .mdc-circular-progress__indeterminate-circle-graphic {
  height: 100%;
}
.mat-mdc-icon-button .mat-mdc-button-persistent-ripple {
  border-radius: var(--%NS%mat-icon-button-container-shape, var(--%NS%mat-sys-corner-full, 50%));
}
.mat-mdc-icon-button[hidden] {
  display: none;
}
.mat-mdc-icon-button.mat-unthemed:not(.mdc-ripple-upgraded):focus::before, .mat-mdc-icon-button.mat-primary:not(.mdc-ripple-upgraded):focus::before, .mat-mdc-icon-button.mat-accent:not(.mdc-ripple-upgraded):focus::before, .mat-mdc-icon-button.mat-warn:not(.mdc-ripple-upgraded):focus::before {
  background: transparent;
  opacity: 1;
}

.mat-mdc-button-progress-indicator-container {
  position: absolute;
  inset-inline-start: 0;
  inset-block-start: 0;
  display: flex;
  align-items: center;
  justify-content: center;
  width: 100%;
  height: 100%;
  box-sizing: border-box;
}

.mat-mdc-button-progress-indicator-shown mat-icon {
  visibility: hidden;
}
`,`@media (forced-colors: active) {
  .mat-mdc-button:not(.mdc-button--outlined),
  .mat-mdc-unelevated-button:not(.mdc-button--outlined),
  .mat-mdc-raised-button:not(.mdc-button--outlined),
  .mat-mdc-outlined-button:not(.mdc-button--outlined),
  .mat-mdc-button-base.mat-tonal-button,
  .mat-mdc-icon-button.mat-mdc-icon-button,
  .mat-mdc-outlined-button .mdc-button__ripple {
    outline: solid 1px;
  }
}
`],encapsulation:2})})()}return t})();var Dk=new g("cdk-dir-doc",{providedIn:"root",factory:()=>m(D)}),Ik=/^(ar|ckb|dv|he|iw|fa|nqo|ps|sd|ug|ur|yi|.*[-_](Adlm|Arab|Hebr|Nkoo|Rohg|Thaa))(?!.*[-_](Latn|Cyrl)($|-|_))($|-|_)/i;function OC(t){let n=t?.toLowerCase()||"";return n==="auto"&&typeof navigator<"u"&&navigator?.language?Ik.test(navigator.language)?"rtl":"ltr":n==="rtl"?"rtl":"ltr"}var Pn=(()=>{class t{get value(){return this.valueSignal()}valueSignal=be("ltr");change=new _e;constructor(){let e=m(Dk,{optional:!0});if(e){let i=e.body?e.body.dir:null,r=e.documentElement?e.documentElement.dir:null;this.valueSignal.set(OC(i||r||"ltr"))}}ngOnDestroy(){this.change.complete()}static \u0275fac=function(i){return new(i||t)};static \u0275prov=R({token:t,factory:t.\u0275fac})}return t})();var Re=(()=>{class t{static \u0275fac=function(i){return new(i||t)};static \u0275mod=X({type:t});static \u0275inj=K({})}return t})();var Rl=(()=>{class t{static \u0275fac=function(i){return new(i||t)};static \u0275mod=X({type:t});static \u0275inj=K({imports:[Re]})}return t})();var FC=new Map([["text",["mat-mdc-button"]],["filled",["mdc-button--unelevated","mat-mdc-unelevated-button"]],["elevated",["mdc-button--raised","mat-mdc-raised-button"]],["outlined",["mdc-button--outlined","mat-mdc-outlined-button"]],["tonal",["mat-tonal-button"]]]),Gr=(()=>{class t extends Rf{get appearance(){return this._appearance}set appearance(e){this.setAppearance(e||this._config?.defaultAppearance||"text")}_appearance=null;constructor(){super();let e=Mk(this._elementRef.nativeElement);e&&this.setAppearance(e)}setAppearance(e){if(e===this._appearance)return;let i=this._elementRef.nativeElement.classList,r=this._appearance?FC.get(this._appearance):null,o=FC.get(e);r&&i.remove(...r),i.add(...o),this._appearance=e}static \u0275fac=function(i){return new(i||t)};static \u0275cmp=(function(){let e=[[["",8,"material-icons",3,"iconPositionEnd",""],["mat-icon",3,"iconPositionEnd",""],["","matButtonIcon","",3,"iconPositionEnd",""],["",8,"material-symbols-outlined",3,"iconPositionEnd",""],["",8,"material-symbols-rounded",3,"iconPositionEnd",""],["",8,"material-symbols-sharp",3,"iconPositionEnd",""]],"*",[["","iconPositionEnd","",8,"material-icons"],["mat-icon","iconPositionEnd",""],["","matButtonIcon","","iconPositionEnd",""],["","iconPositionEnd","",8,"material-symbols-outlined"],["","iconPositionEnd","",8,"material-symbols-rounded"],["","iconPositionEnd","",8,"material-symbols-sharp"]],[["","progressIndicator",""]]],i=[".material-icons:not([iconPositionEnd]), mat-icon:not([iconPositionEnd]), [matButtonIcon]:not([iconPositionEnd]), .material-symbols-outlined:not([iconPositionEnd]), .material-symbols-rounded:not([iconPositionEnd]), .material-symbols-sharp:not([iconPositionEnd])","*",".material-icons[iconPositionEnd], mat-icon[iconPositionEnd], [matButtonIcon][iconPositionEnd], .material-symbols-outlined[iconPositionEnd], .material-symbols-rounded[iconPositionEnd], .material-symbols-sharp[iconPositionEnd]","[progressIndicator]"];function r(o,a){o&1&&(Ze(0,"div",2),re(1,3),nt())}return Q({type:t,selectors:[["button","matButton",""],["a","matButton",""],["button","mat-button",""],["button","mat-raised-button",""],["button","mat-flat-button",""],["button","mat-stroked-button",""],["a","mat-button",""],["a","mat-raised-button",""],["a","mat-flat-button",""],["a","mat-stroked-button",""]],hostAttrs:[1,"mdc-button"],inputs:{appearance:[0,"matButton","appearance"]},exportAs:["matButton","matAnchor"],features:[Ie],ngContentSelectors:i,decls:8,vars:5,consts:[[1,"mat-mdc-button-persistent-ripple"],[1,"mdc-button__label"],[1,"mat-mdc-button-progress-indicator-container"],[1,"mat-focus-indicator"],[1,"mat-mdc-button-touch-target"]],template:function(a,s){a&1&&(Xe(e),zt(0,"span",0),re(1),Ze(2,"span",1),re(3,1),nt(),re(4,2),le(5,r,2,0,"div",2),zt(6,"span",3)(7,"span",4)),a&2&&(ae("mdc-button__ripple",!s._isFab)("mdc-fab__ripple",s._isFab),A(5),de(s.showProgress()?5:-1))},styles:[`.mat-mdc-button-base {
  text-decoration: none;
}
.mat-mdc-button-base .mat-icon {
  min-height: fit-content;
  flex-shrink: 0;
}
@media (hover: none) {
  .mat-mdc-button-base:hover > span.mat-mdc-button-persistent-ripple::before {
    opacity: 0;
  }
}

.mdc-button {
  -webkit-user-select: none;
  user-select: none;
  position: relative;
  display: inline-flex;
  align-items: center;
  justify-content: center;
  box-sizing: border-box;
  min-width: 64px;
  border: none;
  outline: none;
  line-height: inherit;
  -webkit-appearance: none;
  overflow: visible;
  vertical-align: middle;
  background: transparent;
  padding: 0 8px;
}
.mdc-button::-moz-focus-inner {
  padding: 0;
  border: 0;
}
.mdc-button:active {
  outline: none;
}
.mdc-button:hover {
  cursor: pointer;
}
.mdc-button:disabled {
  cursor: default;
  pointer-events: none;
}
.mdc-button[hidden] {
  display: none;
}
.mdc-button .mdc-button__label {
  position: relative;
}

.mat-mdc-button {
  padding: 0 var(--%NS%mat-button-text-horizontal-padding, 12px);
  height: var(--%NS%mat-button-text-container-height, 40px);
  font-family: var(--%NS%mat-button-text-label-text-font, var(--%NS%mat-sys-label-large-font));
  font-size: var(--%NS%mat-button-text-label-text-size, var(--%NS%mat-sys-label-large-size));
  letter-spacing: var(--%NS%mat-button-text-label-text-tracking, var(--%NS%mat-sys-label-large-tracking));
  text-transform: var(--%NS%mat-button-text-label-text-transform);
  font-weight: var(--%NS%mat-button-text-label-text-weight, var(--%NS%mat-sys-label-large-weight));
}
.mat-mdc-button, .mat-mdc-button .mdc-button__ripple {
  border-radius: var(--%NS%mat-button-text-container-shape, var(--%NS%mat-sys-corner-full));
}
.mat-mdc-button:not(:disabled) {
  color: var(--%NS%mat-button-text-label-text-color, var(--%NS%mat-sys-primary));
}
.mat-mdc-button[disabled], .mat-mdc-button.mat-mdc-button-disabled {
  cursor: default;
  pointer-events: none;
  color: var(--%NS%mat-button-text-disabled-label-text-color, color-mix(in srgb, var(--%NS%mat-sys-on-surface) 38%, transparent));
}
.mat-mdc-button.mat-mdc-button-disabled-interactive {
  pointer-events: auto;
}
.mat-mdc-button:has(.material-icons, .material-symbols-outlined, .material-symbols-rounded,
.material-symbols-sharp, mat-icon, [matButtonIcon]) {
  padding: 0 var(--%NS%mat-button-text-with-icon-horizontal-padding, 16px);
}
.mat-mdc-button > .mat-icon {
  margin-right: var(--%NS%mat-button-text-icon-spacing, 8px);
  margin-left: var(--%NS%mat-button-text-icon-offset, -4px);
}
[dir=rtl] .mat-mdc-button > .mat-icon {
  margin-right: var(--%NS%mat-button-text-icon-offset, -4px);
  margin-left: var(--%NS%mat-button-text-icon-spacing, 8px);
}
.mat-mdc-button .mdc-button__label + .mat-icon {
  margin-right: var(--%NS%mat-button-text-icon-offset, -4px);
  margin-left: var(--%NS%mat-button-text-icon-spacing, 8px);
}
[dir=rtl] .mat-mdc-button .mdc-button__label + .mat-icon {
  margin-right: var(--%NS%mat-button-text-icon-spacing, 8px);
  margin-left: var(--%NS%mat-button-text-icon-offset, -4px);
}
.mat-mdc-button .mat-ripple-element {
  background-color: var(--%NS%mat-button-text-ripple-color, color-mix(in srgb, var(--%NS%mat-sys-primary) calc(var(--%NS%mat-sys-pressed-state-layer-opacity) * 100%), transparent));
}
.mat-mdc-button .mat-mdc-button-persistent-ripple::before {
  background-color: var(--%NS%mat-button-text-state-layer-color, var(--%NS%mat-sys-primary));
}
.mat-mdc-button.mat-mdc-button-disabled .mat-mdc-button-persistent-ripple::before {
  background-color: var(--%NS%mat-button-text-disabled-state-layer-color, var(--%NS%mat-sys-on-surface-variant));
}
.mat-mdc-button:hover > .mat-mdc-button-persistent-ripple::before {
  opacity: var(--%NS%mat-button-text-hover-state-layer-opacity, var(--%NS%mat-sys-hover-state-layer-opacity));
}
.mat-mdc-button.cdk-program-focused > .mat-mdc-button-persistent-ripple::before, .mat-mdc-button.cdk-keyboard-focused > .mat-mdc-button-persistent-ripple::before, .mat-mdc-button.mat-mdc-button-disabled-interactive:focus > .mat-mdc-button-persistent-ripple::before {
  opacity: var(--%NS%mat-button-text-focus-state-layer-opacity, var(--%NS%mat-sys-focus-state-layer-opacity));
}
.mat-mdc-button:active > .mat-mdc-button-persistent-ripple::before {
  opacity: var(--%NS%mat-button-text-pressed-state-layer-opacity, var(--%NS%mat-sys-pressed-state-layer-opacity));
}
.mat-mdc-button .mat-mdc-button-touch-target {
  position: absolute;
  top: 50%;
  height: var(--%NS%mat-button-text-touch-target-size, 48px);
  display: var(--%NS%mat-button-text-touch-target-display, block);
  left: 0;
  right: 0;
  transform: translateY(-50%);
}

.mat-mdc-unelevated-button {
  transition: box-shadow 280ms cubic-bezier(0.4, 0, 0.2, 1);
  height: var(--%NS%mat-button-filled-container-height, 40px);
  font-family: var(--%NS%mat-button-filled-label-text-font, var(--%NS%mat-sys-label-large-font));
  font-size: var(--%NS%mat-button-filled-label-text-size, var(--%NS%mat-sys-label-large-size));
  letter-spacing: var(--%NS%mat-button-filled-label-text-tracking, var(--%NS%mat-sys-label-large-tracking));
  text-transform: var(--%NS%mat-button-filled-label-text-transform);
  font-weight: var(--%NS%mat-button-filled-label-text-weight, var(--%NS%mat-sys-label-large-weight));
  padding: 0 var(--%NS%mat-button-filled-horizontal-padding, 24px);
}
.mat-mdc-unelevated-button > .mat-icon {
  margin-right: var(--%NS%mat-button-filled-icon-spacing, 8px);
  margin-left: var(--%NS%mat-button-filled-icon-offset, -8px);
}
[dir=rtl] .mat-mdc-unelevated-button > .mat-icon {
  margin-right: var(--%NS%mat-button-filled-icon-offset, -8px);
  margin-left: var(--%NS%mat-button-filled-icon-spacing, 8px);
}
.mat-mdc-unelevated-button .mdc-button__label + .mat-icon {
  margin-right: var(--%NS%mat-button-filled-icon-offset, -8px);
  margin-left: var(--%NS%mat-button-filled-icon-spacing, 8px);
}
[dir=rtl] .mat-mdc-unelevated-button .mdc-button__label + .mat-icon {
  margin-right: var(--%NS%mat-button-filled-icon-spacing, 8px);
  margin-left: var(--%NS%mat-button-filled-icon-offset, -8px);
}
.mat-mdc-unelevated-button .mat-ripple-element {
  background-color: var(--%NS%mat-button-filled-ripple-color, color-mix(in srgb, var(--%NS%mat-sys-on-primary) calc(var(--%NS%mat-sys-pressed-state-layer-opacity) * 100%), transparent));
}
.mat-mdc-unelevated-button .mat-mdc-button-persistent-ripple::before {
  background-color: var(--%NS%mat-button-filled-state-layer-color, var(--%NS%mat-sys-on-primary));
}
.mat-mdc-unelevated-button.mat-mdc-button-disabled .mat-mdc-button-persistent-ripple::before {
  background-color: var(--%NS%mat-button-filled-disabled-state-layer-color, var(--%NS%mat-sys-on-surface-variant));
}
.mat-mdc-unelevated-button:hover > .mat-mdc-button-persistent-ripple::before {
  opacity: var(--%NS%mat-button-filled-hover-state-layer-opacity, var(--%NS%mat-sys-hover-state-layer-opacity));
}
.mat-mdc-unelevated-button.cdk-program-focused > .mat-mdc-button-persistent-ripple::before, .mat-mdc-unelevated-button.cdk-keyboard-focused > .mat-mdc-button-persistent-ripple::before, .mat-mdc-unelevated-button.mat-mdc-button-disabled-interactive:focus > .mat-mdc-button-persistent-ripple::before {
  opacity: var(--%NS%mat-button-filled-focus-state-layer-opacity, var(--%NS%mat-sys-focus-state-layer-opacity));
}
.mat-mdc-unelevated-button:active > .mat-mdc-button-persistent-ripple::before {
  opacity: var(--%NS%mat-button-filled-pressed-state-layer-opacity, var(--%NS%mat-sys-pressed-state-layer-opacity));
}
.mat-mdc-unelevated-button .mat-mdc-button-touch-target {
  position: absolute;
  top: 50%;
  height: var(--%NS%mat-button-filled-touch-target-size, 48px);
  display: var(--%NS%mat-button-filled-touch-target-display, block);
  left: 0;
  right: 0;
  transform: translateY(-50%);
}
.mat-mdc-unelevated-button:not(:disabled) {
  color: var(--%NS%mat-button-filled-label-text-color, var(--%NS%mat-sys-on-primary));
  background-color: var(--%NS%mat-button-filled-container-color, var(--%NS%mat-sys-primary));
}
.mat-mdc-unelevated-button, .mat-mdc-unelevated-button .mdc-button__ripple {
  border-radius: var(--%NS%mat-button-filled-container-shape, var(--%NS%mat-sys-corner-full));
}
.mat-mdc-unelevated-button .mat-mdc-button-progress-indicator-container {
  --%NS%mat-progress-spinner-active-indicator-color: var(--%NS%mat-button-filled-progress-active-indicator-color, var(--%NS%mat-sys-on-primary));
}
.mat-mdc-unelevated-button[disabled], .mat-mdc-unelevated-button.mat-mdc-button-disabled {
  cursor: default;
  pointer-events: none;
  color: var(--%NS%mat-button-filled-disabled-label-text-color, color-mix(in srgb, var(--%NS%mat-sys-on-surface) 38%, transparent));
  background-color: var(--%NS%mat-button-filled-disabled-container-color, color-mix(in srgb, var(--%NS%mat-sys-on-surface) 12%, transparent));
}
.mat-mdc-unelevated-button.mat-mdc-button-disabled-interactive {
  pointer-events: auto;
}

.mat-mdc-raised-button {
  transition: box-shadow 280ms cubic-bezier(0.4, 0, 0.2, 1);
  box-shadow: var(--%NS%mat-button-protected-container-elevation-shadow, var(--%NS%mat-sys-level1));
  height: var(--%NS%mat-button-protected-container-height, 40px);
  font-family: var(--%NS%mat-button-protected-label-text-font, var(--%NS%mat-sys-label-large-font));
  font-size: var(--%NS%mat-button-protected-label-text-size, var(--%NS%mat-sys-label-large-size));
  letter-spacing: var(--%NS%mat-button-protected-label-text-tracking, var(--%NS%mat-sys-label-large-tracking));
  text-transform: var(--%NS%mat-button-protected-label-text-transform);
  font-weight: var(--%NS%mat-button-protected-label-text-weight, var(--%NS%mat-sys-label-large-weight));
  padding: 0 var(--%NS%mat-button-protected-horizontal-padding, 24px);
}
.mat-mdc-raised-button > .mat-icon {
  margin-right: var(--%NS%mat-button-protected-icon-spacing, 8px);
  margin-left: var(--%NS%mat-button-protected-icon-offset, -8px);
}
[dir=rtl] .mat-mdc-raised-button > .mat-icon {
  margin-right: var(--%NS%mat-button-protected-icon-offset, -8px);
  margin-left: var(--%NS%mat-button-protected-icon-spacing, 8px);
}
.mat-mdc-raised-button .mdc-button__label + .mat-icon {
  margin-right: var(--%NS%mat-button-protected-icon-offset, -8px);
  margin-left: var(--%NS%mat-button-protected-icon-spacing, 8px);
}
[dir=rtl] .mat-mdc-raised-button .mdc-button__label + .mat-icon {
  margin-right: var(--%NS%mat-button-protected-icon-spacing, 8px);
  margin-left: var(--%NS%mat-button-protected-icon-offset, -8px);
}
.mat-mdc-raised-button .mat-ripple-element {
  background-color: var(--%NS%mat-button-protected-ripple-color, color-mix(in srgb, var(--%NS%mat-sys-primary) calc(var(--%NS%mat-sys-pressed-state-layer-opacity) * 100%), transparent));
}
.mat-mdc-raised-button .mat-mdc-button-persistent-ripple::before {
  background-color: var(--%NS%mat-button-protected-state-layer-color, var(--%NS%mat-sys-primary));
}
.mat-mdc-raised-button.mat-mdc-button-disabled .mat-mdc-button-persistent-ripple::before {
  background-color: var(--%NS%mat-button-protected-disabled-state-layer-color, var(--%NS%mat-sys-on-surface-variant));
}
.mat-mdc-raised-button:hover > .mat-mdc-button-persistent-ripple::before {
  opacity: var(--%NS%mat-button-protected-hover-state-layer-opacity, var(--%NS%mat-sys-hover-state-layer-opacity));
}
.mat-mdc-raised-button.cdk-program-focused > .mat-mdc-button-persistent-ripple::before, .mat-mdc-raised-button.cdk-keyboard-focused > .mat-mdc-button-persistent-ripple::before, .mat-mdc-raised-button.mat-mdc-button-disabled-interactive:focus > .mat-mdc-button-persistent-ripple::before {
  opacity: var(--%NS%mat-button-protected-focus-state-layer-opacity, var(--%NS%mat-sys-focus-state-layer-opacity));
}
.mat-mdc-raised-button:active > .mat-mdc-button-persistent-ripple::before {
  opacity: var(--%NS%mat-button-protected-pressed-state-layer-opacity, var(--%NS%mat-sys-pressed-state-layer-opacity));
}
.mat-mdc-raised-button .mat-mdc-button-touch-target {
  position: absolute;
  top: 50%;
  height: var(--%NS%mat-button-protected-touch-target-size, 48px);
  display: var(--%NS%mat-button-protected-touch-target-display, block);
  left: 0;
  right: 0;
  transform: translateY(-50%);
}
.mat-mdc-raised-button:not(:disabled) {
  color: var(--%NS%mat-button-protected-label-text-color, var(--%NS%mat-sys-primary));
  background-color: var(--%NS%mat-button-protected-container-color, var(--%NS%mat-sys-surface));
}
.mat-mdc-raised-button, .mat-mdc-raised-button .mdc-button__ripple {
  border-radius: var(--%NS%mat-button-protected-container-shape, var(--%NS%mat-sys-corner-full));
}
@media (hover: hover) {
  .mat-mdc-raised-button:hover {
    box-shadow: var(--%NS%mat-button-protected-hover-container-elevation-shadow, var(--%NS%mat-sys-level2));
  }
}
.mat-mdc-raised-button:focus {
  box-shadow: var(--%NS%mat-button-protected-focus-container-elevation-shadow, var(--%NS%mat-sys-level1));
}
.mat-mdc-raised-button:active, .mat-mdc-raised-button:focus:active {
  box-shadow: var(--%NS%mat-button-protected-pressed-container-elevation-shadow, var(--%NS%mat-sys-level1));
}
.mat-mdc-raised-button[disabled], .mat-mdc-raised-button.mat-mdc-button-disabled {
  cursor: default;
  pointer-events: none;
  color: var(--%NS%mat-button-protected-disabled-label-text-color, color-mix(in srgb, var(--%NS%mat-sys-on-surface) 38%, transparent));
  background-color: var(--%NS%mat-button-protected-disabled-container-color, color-mix(in srgb, var(--%NS%mat-sys-on-surface) 12%, transparent));
}
.mat-mdc-raised-button[disabled].mat-mdc-button-disabled, .mat-mdc-raised-button.mat-mdc-button-disabled.mat-mdc-button-disabled {
  box-shadow: var(--%NS%mat-button-protected-disabled-container-elevation-shadow, var(--%NS%mat-sys-level0));
}
.mat-mdc-raised-button.mat-mdc-button-disabled-interactive {
  pointer-events: auto;
}

.mat-mdc-outlined-button {
  border-style: solid;
  transition: border 280ms cubic-bezier(0.4, 0, 0.2, 1);
  height: var(--%NS%mat-button-outlined-container-height, 40px);
  font-family: var(--%NS%mat-button-outlined-label-text-font, var(--%NS%mat-sys-label-large-font));
  font-size: var(--%NS%mat-button-outlined-label-text-size, var(--%NS%mat-sys-label-large-size));
  letter-spacing: var(--%NS%mat-button-outlined-label-text-tracking, var(--%NS%mat-sys-label-large-tracking));
  text-transform: var(--%NS%mat-button-outlined-label-text-transform);
  font-weight: var(--%NS%mat-button-outlined-label-text-weight, var(--%NS%mat-sys-label-large-weight));
  border-radius: var(--%NS%mat-button-outlined-container-shape, var(--%NS%mat-sys-corner-full));
  border-width: var(--%NS%mat-button-outlined-outline-width, 1px);
  padding: 0 var(--%NS%mat-button-outlined-horizontal-padding, 24px);
}
.mat-mdc-outlined-button > .mat-icon {
  margin-right: var(--%NS%mat-button-outlined-icon-spacing, 8px);
  margin-left: var(--%NS%mat-button-outlined-icon-offset, -8px);
}
[dir=rtl] .mat-mdc-outlined-button > .mat-icon {
  margin-right: var(--%NS%mat-button-outlined-icon-offset, -8px);
  margin-left: var(--%NS%mat-button-outlined-icon-spacing, 8px);
}
.mat-mdc-outlined-button .mdc-button__label + .mat-icon {
  margin-right: var(--%NS%mat-button-outlined-icon-offset, -8px);
  margin-left: var(--%NS%mat-button-outlined-icon-spacing, 8px);
}
[dir=rtl] .mat-mdc-outlined-button .mdc-button__label + .mat-icon {
  margin-right: var(--%NS%mat-button-outlined-icon-spacing, 8px);
  margin-left: var(--%NS%mat-button-outlined-icon-offset, -8px);
}
.mat-mdc-outlined-button .mat-ripple-element {
  background-color: var(--%NS%mat-button-outlined-ripple-color, color-mix(in srgb, var(--%NS%mat-sys-primary) calc(var(--%NS%mat-sys-pressed-state-layer-opacity) * 100%), transparent));
}
.mat-mdc-outlined-button .mat-mdc-button-persistent-ripple::before {
  background-color: var(--%NS%mat-button-outlined-state-layer-color, var(--%NS%mat-sys-primary));
}
.mat-mdc-outlined-button.mat-mdc-button-disabled .mat-mdc-button-persistent-ripple::before {
  background-color: var(--%NS%mat-button-outlined-disabled-state-layer-color, var(--%NS%mat-sys-on-surface-variant));
}
.mat-mdc-outlined-button:hover > .mat-mdc-button-persistent-ripple::before {
  opacity: var(--%NS%mat-button-outlined-hover-state-layer-opacity, var(--%NS%mat-sys-hover-state-layer-opacity));
}
.mat-mdc-outlined-button.cdk-program-focused > .mat-mdc-button-persistent-ripple::before, .mat-mdc-outlined-button.cdk-keyboard-focused > .mat-mdc-button-persistent-ripple::before, .mat-mdc-outlined-button.mat-mdc-button-disabled-interactive:focus > .mat-mdc-button-persistent-ripple::before {
  opacity: var(--%NS%mat-button-outlined-focus-state-layer-opacity, var(--%NS%mat-sys-focus-state-layer-opacity));
}
.mat-mdc-outlined-button:active > .mat-mdc-button-persistent-ripple::before {
  opacity: var(--%NS%mat-button-outlined-pressed-state-layer-opacity, var(--%NS%mat-sys-pressed-state-layer-opacity));
}
.mat-mdc-outlined-button .mat-mdc-button-touch-target {
  position: absolute;
  top: 50%;
  height: var(--%NS%mat-button-outlined-touch-target-size, 48px);
  display: var(--%NS%mat-button-outlined-touch-target-display, block);
  left: 0;
  right: 0;
  transform: translateY(-50%);
}
.mat-mdc-outlined-button:not(:disabled) {
  color: var(--%NS%mat-button-outlined-label-text-color, var(--%NS%mat-sys-primary));
  border-color: var(--%NS%mat-button-outlined-outline-color, var(--%NS%mat-sys-outline));
}
.mat-mdc-outlined-button[disabled], .mat-mdc-outlined-button.mat-mdc-button-disabled {
  cursor: default;
  pointer-events: none;
  color: var(--%NS%mat-button-outlined-disabled-label-text-color, color-mix(in srgb, var(--%NS%mat-sys-on-surface) 38%, transparent));
  border-color: var(--%NS%mat-button-outlined-disabled-outline-color, color-mix(in srgb, var(--%NS%mat-sys-on-surface) 12%, transparent));
}
.mat-mdc-outlined-button.mat-mdc-button-disabled-interactive {
  pointer-events: auto;
}

.mat-tonal-button {
  transition: box-shadow 280ms cubic-bezier(0.4, 0, 0.2, 1);
  height: var(--%NS%mat-button-tonal-container-height, 40px);
  font-family: var(--%NS%mat-button-tonal-label-text-font, var(--%NS%mat-sys-label-large-font));
  font-size: var(--%NS%mat-button-tonal-label-text-size, var(--%NS%mat-sys-label-large-size));
  letter-spacing: var(--%NS%mat-button-tonal-label-text-tracking, var(--%NS%mat-sys-label-large-tracking));
  text-transform: var(--%NS%mat-button-tonal-label-text-transform);
  font-weight: var(--%NS%mat-button-tonal-label-text-weight, var(--%NS%mat-sys-label-large-weight));
  padding: 0 var(--%NS%mat-button-tonal-horizontal-padding, 24px);
}
.mat-tonal-button:not(:disabled) {
  color: var(--%NS%mat-button-tonal-label-text-color, var(--%NS%mat-sys-on-secondary-container));
  background-color: var(--%NS%mat-button-tonal-container-color, var(--%NS%mat-sys-secondary-container));
}
.mat-tonal-button, .mat-tonal-button .mdc-button__ripple {
  border-radius: var(--%NS%mat-button-tonal-container-shape, var(--%NS%mat-sys-corner-full));
}
.mat-tonal-button[disabled], .mat-tonal-button.mat-mdc-button-disabled {
  cursor: default;
  pointer-events: none;
  color: var(--%NS%mat-button-tonal-disabled-label-text-color, color-mix(in srgb, var(--%NS%mat-sys-on-surface) 38%, transparent));
  background-color: var(--%NS%mat-button-tonal-disabled-container-color, color-mix(in srgb, var(--%NS%mat-sys-on-surface) 12%, transparent));
}
.mat-tonal-button.mat-mdc-button-disabled-interactive {
  pointer-events: auto;
}
.mat-tonal-button > .mat-icon {
  margin-right: var(--%NS%mat-button-tonal-icon-spacing, 8px);
  margin-left: var(--%NS%mat-button-tonal-icon-offset, -8px);
}
[dir=rtl] .mat-tonal-button > .mat-icon {
  margin-right: var(--%NS%mat-button-tonal-icon-offset, -8px);
  margin-left: var(--%NS%mat-button-tonal-icon-spacing, 8px);
}
.mat-tonal-button .mdc-button__label + .mat-icon {
  margin-right: var(--%NS%mat-button-tonal-icon-offset, -8px);
  margin-left: var(--%NS%mat-button-tonal-icon-spacing, 8px);
}
[dir=rtl] .mat-tonal-button .mdc-button__label + .mat-icon {
  margin-right: var(--%NS%mat-button-tonal-icon-spacing, 8px);
  margin-left: var(--%NS%mat-button-tonal-icon-offset, -8px);
}
.mat-tonal-button .mat-ripple-element {
  background-color: var(--%NS%mat-button-tonal-ripple-color, color-mix(in srgb, var(--%NS%mat-sys-on-secondary-container) calc(var(--%NS%mat-sys-pressed-state-layer-opacity) * 100%), transparent));
}
.mat-tonal-button .mat-mdc-button-persistent-ripple::before {
  background-color: var(--%NS%mat-button-tonal-state-layer-color, var(--%NS%mat-sys-on-secondary-container));
}
.mat-tonal-button.mat-mdc-button-disabled .mat-mdc-button-persistent-ripple::before {
  background-color: var(--%NS%mat-button-tonal-disabled-state-layer-color, var(--%NS%mat-sys-on-surface-variant));
}
.mat-tonal-button:hover > .mat-mdc-button-persistent-ripple::before {
  opacity: var(--%NS%mat-button-tonal-hover-state-layer-opacity, var(--%NS%mat-sys-hover-state-layer-opacity));
}
.mat-tonal-button.cdk-program-focused > .mat-mdc-button-persistent-ripple::before, .mat-tonal-button.cdk-keyboard-focused > .mat-mdc-button-persistent-ripple::before, .mat-tonal-button.mat-mdc-button-disabled-interactive:focus > .mat-mdc-button-persistent-ripple::before {
  opacity: var(--%NS%mat-button-tonal-focus-state-layer-opacity, var(--%NS%mat-sys-focus-state-layer-opacity));
}
.mat-tonal-button:active > .mat-mdc-button-persistent-ripple::before {
  opacity: var(--%NS%mat-button-tonal-pressed-state-layer-opacity, var(--%NS%mat-sys-pressed-state-layer-opacity));
}
.mat-tonal-button .mat-mdc-button-touch-target {
  position: absolute;
  top: 50%;
  height: var(--%NS%mat-button-tonal-touch-target-size, 48px);
  display: var(--%NS%mat-button-tonal-touch-target-display, block);
  left: 0;
  right: 0;
  transform: translateY(-50%);
}

.mat-mdc-button,
.mat-mdc-unelevated-button,
.mat-mdc-raised-button,
.mat-mdc-outlined-button,
.mat-tonal-button {
  -webkit-tap-highlight-color: transparent;
}
.mat-mdc-button .mat-mdc-button-ripple,
.mat-mdc-button .mat-mdc-button-persistent-ripple,
.mat-mdc-button .mat-mdc-button-persistent-ripple::before,
.mat-mdc-unelevated-button .mat-mdc-button-ripple,
.mat-mdc-unelevated-button .mat-mdc-button-persistent-ripple,
.mat-mdc-unelevated-button .mat-mdc-button-persistent-ripple::before,
.mat-mdc-raised-button .mat-mdc-button-ripple,
.mat-mdc-raised-button .mat-mdc-button-persistent-ripple,
.mat-mdc-raised-button .mat-mdc-button-persistent-ripple::before,
.mat-mdc-outlined-button .mat-mdc-button-ripple,
.mat-mdc-outlined-button .mat-mdc-button-persistent-ripple,
.mat-mdc-outlined-button .mat-mdc-button-persistent-ripple::before,
.mat-tonal-button .mat-mdc-button-ripple,
.mat-tonal-button .mat-mdc-button-persistent-ripple,
.mat-tonal-button .mat-mdc-button-persistent-ripple::before {
  top: 0;
  left: 0;
  right: 0;
  bottom: 0;
  position: absolute;
  pointer-events: none;
  border-radius: inherit;
}
.mat-mdc-button .mat-mdc-button-ripple,
.mat-mdc-unelevated-button .mat-mdc-button-ripple,
.mat-mdc-raised-button .mat-mdc-button-ripple,
.mat-mdc-outlined-button .mat-mdc-button-ripple,
.mat-tonal-button .mat-mdc-button-ripple {
  overflow: hidden;
}
.mat-mdc-button .mat-mdc-button-persistent-ripple::before,
.mat-mdc-unelevated-button .mat-mdc-button-persistent-ripple::before,
.mat-mdc-raised-button .mat-mdc-button-persistent-ripple::before,
.mat-mdc-outlined-button .mat-mdc-button-persistent-ripple::before,
.mat-tonal-button .mat-mdc-button-persistent-ripple::before {
  content: "";
  opacity: 0;
}
.mat-mdc-button .mdc-button__label,
.mat-mdc-button .mat-icon,
.mat-mdc-unelevated-button .mdc-button__label,
.mat-mdc-unelevated-button .mat-icon,
.mat-mdc-raised-button .mdc-button__label,
.mat-mdc-raised-button .mat-icon,
.mat-mdc-outlined-button .mdc-button__label,
.mat-mdc-outlined-button .mat-icon,
.mat-tonal-button .mdc-button__label,
.mat-tonal-button .mat-icon {
  z-index: 1;
  position: relative;
}
.mat-mdc-button .mat-focus-indicator,
.mat-mdc-unelevated-button .mat-focus-indicator,
.mat-mdc-raised-button .mat-focus-indicator,
.mat-mdc-outlined-button .mat-focus-indicator,
.mat-tonal-button .mat-focus-indicator {
  top: 0;
  left: 0;
  right: 0;
  bottom: 0;
  position: absolute;
  border-radius: inherit;
}
.mat-mdc-button:focus-visible > .mat-focus-indicator::before,
.mat-mdc-unelevated-button:focus-visible > .mat-focus-indicator::before,
.mat-mdc-raised-button:focus-visible > .mat-focus-indicator::before,
.mat-mdc-outlined-button:focus-visible > .mat-focus-indicator::before,
.mat-tonal-button:focus-visible > .mat-focus-indicator::before {
  content: "";
  border-radius: inherit;
}
.mat-mdc-button._mat-animation-noopable,
.mat-mdc-unelevated-button._mat-animation-noopable,
.mat-mdc-raised-button._mat-animation-noopable,
.mat-mdc-outlined-button._mat-animation-noopable,
.mat-tonal-button._mat-animation-noopable {
  transition: none !important;
  animation: none !important;
}
.mat-mdc-button > .mat-icon,
.mat-mdc-unelevated-button > .mat-icon,
.mat-mdc-raised-button > .mat-icon,
.mat-mdc-outlined-button > .mat-icon,
.mat-tonal-button > .mat-icon {
  display: inline-block;
  position: relative;
  vertical-align: top;
  font-size: 1.125rem;
  height: 1.125rem;
  width: 1.125rem;
}

.mat-mdc-outlined-button .mat-mdc-button-ripple,
.mat-mdc-outlined-button .mdc-button__ripple {
  top: -1px;
  left: -1px;
  bottom: -1px;
  right: -1px;
}

.mat-mdc-unelevated-button .mat-focus-indicator::before,
.mat-tonal-button .mat-focus-indicator::before,
.mat-mdc-raised-button .mat-focus-indicator::before {
  margin: calc(calc(var(--%NS%mat-focus-indicator-border-width, 3px) + 2px) * -1);
}

.mat-mdc-outlined-button .mat-focus-indicator::before {
  margin: calc(calc(var(--%NS%mat-focus-indicator-border-width, 3px) + 3px) * -1);
}

.mat-mdc-button-progress-indicator-container {
  position: absolute;
  inset-inline-start: 0;
  inset-block-start: 0;
  display: flex;
  align-items: center;
  justify-content: center;
  width: 100%;
  height: 100%;
  box-sizing: border-box;
}

.mat-mdc-button-progress-indicator-shown mat-icon,
.mat-mdc-button-progress-indicator-shown [matButtonIcon],
.mat-mdc-button-progress-indicator-shown .mdc-button__label {
  visibility: hidden;
}
`,`@media (forced-colors: active) {
  .mat-mdc-button:not(.mdc-button--outlined),
  .mat-mdc-unelevated-button:not(.mdc-button--outlined),
  .mat-mdc-raised-button:not(.mdc-button--outlined),
  .mat-mdc-outlined-button:not(.mdc-button--outlined),
  .mat-mdc-button-base.mat-tonal-button,
  .mat-mdc-icon-button.mat-mdc-icon-button,
  .mat-mdc-outlined-button .mdc-button__ripple {
    outline: solid 1px;
  }
}
`],encapsulation:2})})()}return t})();function Mk(t){return t.hasAttribute("mat-raised-button")?"elevated":t.hasAttribute("mat-stroked-button")?"outlined":t.hasAttribute("mat-flat-button")?"filled":t.hasAttribute("mat-button")?"text":null}var xa=(()=>{class t{static \u0275fac=function(i){return new(i||t)};static \u0275mod=X({type:t});static \u0275inj=K({imports:[Rl,Re]})}return t})();var Nk=new g("MAT_CARD_CONFIG"),Ol=(()=>{class t{appearance;constructor(){let e=m(Nk,{optional:!0});this.appearance=e?.appearance||"raised"}static \u0275fac=function(i){return new(i||t)};static \u0275cmp=(function(){return Q({type:t,selectors:[["mat-card"]],hostAttrs:[1,"mat-mdc-card","mdc-card"],hostVars:8,hostBindings:function(r,o){r&2&&ae("mat-mdc-card-outlined",o.appearance==="outlined")("mdc-card--outlined",o.appearance==="outlined")("mat-mdc-card-filled",o.appearance==="filled")("mdc-card--filled",o.appearance==="filled")},inputs:{appearance:"appearance"},exportAs:["matCard"],ngContentSelectors:["*"],decls:1,vars:0,template:function(r,o){r&1&&(Xe(),re(0))},styles:[`.mat-mdc-card {
  display: flex;
  flex-direction: column;
  box-sizing: border-box;
  position: relative;
  border-style: solid;
  border-width: 0;
  background-color: var(--%NS%mat-card-elevated-container-color, var(--%NS%mat-sys-surface-container-low));
  border-color: var(--%NS%mat-card-elevated-container-color, var(--%NS%mat-sys-surface-container-low));
  border-radius: var(--%NS%mat-card-elevated-container-shape, var(--%NS%mat-sys-corner-medium));
  box-shadow: var(--%NS%mat-card-elevated-container-elevation, var(--%NS%mat-sys-level1));
}
.mat-mdc-card::after {
  position: absolute;
  top: 0;
  left: 0;
  width: 100%;
  height: 100%;
  border: solid 1px transparent;
  content: "";
  display: block;
  pointer-events: none;
  box-sizing: border-box;
  border-radius: var(--%NS%mat-card-elevated-container-shape, var(--%NS%mat-sys-corner-medium));
}

.mat-mdc-card-outlined {
  background-color: var(--%NS%mat-card-outlined-container-color, var(--%NS%mat-sys-surface));
  border-radius: var(--%NS%mat-card-outlined-container-shape, var(--%NS%mat-sys-corner-medium));
  border-width: var(--%NS%mat-card-outlined-outline-width, 1px);
  border-color: var(--%NS%mat-card-outlined-outline-color, var(--%NS%mat-sys-outline-variant));
  box-shadow: var(--%NS%mat-card-outlined-container-elevation, var(--%NS%mat-sys-level0));
}
.mat-mdc-card-outlined::after {
  border: none;
}

.mat-mdc-card-filled {
  background-color: var(--%NS%mat-card-filled-container-color, var(--%NS%mat-sys-surface-container-highest));
  border-radius: var(--%NS%mat-card-filled-container-shape, var(--%NS%mat-sys-corner-medium));
  box-shadow: var(--%NS%mat-card-filled-container-elevation, var(--%NS%mat-sys-level0));
}

.mdc-card__media {
  position: relative;
  box-sizing: border-box;
  background-repeat: no-repeat;
  background-position: center;
  background-size: cover;
}
.mdc-card__media::before {
  display: block;
  content: "";
}
.mdc-card__media:first-child {
  border-top-left-radius: inherit;
  border-top-right-radius: inherit;
}
.mdc-card__media:last-child {
  border-bottom-left-radius: inherit;
  border-bottom-right-radius: inherit;
}

.mat-mdc-card-actions {
  display: flex;
  flex-direction: row;
  align-items: center;
  box-sizing: border-box;
  min-height: 52px;
  padding: 8px;
}

.mat-mdc-card-title {
  font-family: var(--%NS%mat-card-title-text-font, var(--%NS%mat-sys-title-large-font));
  line-height: var(--%NS%mat-card-title-text-line-height, var(--%NS%mat-sys-title-large-line-height));
  font-size: var(--%NS%mat-card-title-text-size, var(--%NS%mat-sys-title-large-size));
  letter-spacing: var(--%NS%mat-card-title-text-tracking, var(--%NS%mat-sys-title-large-tracking));
  font-weight: var(--%NS%mat-card-title-text-weight, var(--%NS%mat-sys-title-large-weight));
}

.mat-mdc-card-subtitle {
  color: var(--%NS%mat-card-subtitle-text-color, var(--%NS%mat-sys-on-surface));
  font-family: var(--%NS%mat-card-subtitle-text-font, var(--%NS%mat-sys-title-medium-font));
  line-height: var(--%NS%mat-card-subtitle-text-line-height, var(--%NS%mat-sys-title-medium-line-height));
  font-size: var(--%NS%mat-card-subtitle-text-size, var(--%NS%mat-sys-title-medium-size));
  letter-spacing: var(--%NS%mat-card-subtitle-text-tracking, var(--%NS%mat-sys-title-medium-tracking));
  font-weight: var(--%NS%mat-card-subtitle-text-weight, var(--%NS%mat-sys-title-medium-weight));
}

.mat-mdc-card-title,
.mat-mdc-card-subtitle {
  display: block;
  margin: 0;
}
.mat-mdc-card-avatar ~ .mat-mdc-card-header-text .mat-mdc-card-title,
.mat-mdc-card-avatar ~ .mat-mdc-card-header-text .mat-mdc-card-subtitle {
  padding: 16px 16px 0;
}

.mat-mdc-card-header {
  display: flex;
  padding: 16px 16px 0;
}

.mat-mdc-card-content {
  display: block;
  padding: 0 16px;
}
.mat-mdc-card-content:first-child {
  padding-top: 16px;
}
.mat-mdc-card-content:last-child {
  padding-bottom: 16px;
}

.mat-mdc-card-title-group {
  display: flex;
  justify-content: space-between;
  width: 100%;
}

.mat-mdc-card-avatar {
  height: 40px;
  width: 40px;
  border-radius: 50%;
  flex-shrink: 0;
  margin-bottom: 16px;
  object-fit: cover;
}
.mat-mdc-card-avatar ~ .mat-mdc-card-header-text .mat-mdc-card-subtitle,
.mat-mdc-card-avatar ~ .mat-mdc-card-header-text .mat-mdc-card-title {
  line-height: normal;
}

.mat-mdc-card-sm-image {
  width: 80px;
  height: 80px;
}

.mat-mdc-card-md-image {
  width: 112px;
  height: 112px;
}

.mat-mdc-card-lg-image {
  width: 152px;
  height: 152px;
}

.mat-mdc-card-xl-image {
  width: 240px;
  height: 240px;
}

.mat-mdc-card-subtitle ~ .mat-mdc-card-title,
.mat-mdc-card-title ~ .mat-mdc-card-subtitle,
.mat-mdc-card-header .mat-mdc-card-header-text .mat-mdc-card-title,
.mat-mdc-card-header .mat-mdc-card-header-text .mat-mdc-card-subtitle,
.mat-mdc-card-title-group .mat-mdc-card-title,
.mat-mdc-card-title-group .mat-mdc-card-subtitle {
  padding-top: 0;
}

.mat-mdc-card-content > :last-child:not(.mat-mdc-card-footer) {
  margin-bottom: 0;
}

.mat-mdc-card-actions-align-end {
  justify-content: flex-end;
}
`],encapsulation:2})})()}return t})();var Fl=(()=>{class t{static \u0275fac=function(i){return new(i||t)};static \u0275mod=X({type:t});static \u0275inj=K({imports:[Re]})}return t})();var $C=(()=>{class t{_renderer;_elementRef;onChange=e=>{};onTouched=()=>{};constructor(e,i){this._renderer=e,this._elementRef=i}setProperty(e,i){this._renderer.setProperty(this._elementRef.nativeElement,e,i)}registerOnTouched(e){this.onTouched=e}registerOnChange(e){this.onChange=e}setDisabledState(e){this.setProperty("disabled",e)}static \u0275fac=function(i){return new(i||t)(We(Ae),We(H))};static \u0275dir=L({type:t})}return t})(),Tk=(()=>{class t extends $C{static \u0275fac=(()=>{let e;return function(r){return(e||(e=Mt(t)))(r||t)}})();static \u0275dir=L({type:t,features:[Ie]})}return t})(),Pf=new g("");var Ak={provide:Pf,useExisting:Et(()=>GC),multi:!0};function kk(){let t=$t()?$t().getUserAgent():"";return/android (\d+)/.test(t.toLowerCase())}var Rk=new g(""),GC=(()=>{class t extends $C{_compositionMode;_composing=!1;constructor(e,i,r){super(e,i),this._compositionMode=r,this._compositionMode==null&&(this._compositionMode=!kk())}writeValue(e){let i=e??"";this.setProperty("value",i)}_handleInput(e){(!this._compositionMode||this._compositionMode&&!this._composing)&&this.onChange(e)}_compositionStart(){this._composing=!0}_compositionEnd(e){this._composing=!1,this._compositionMode&&this.onChange(e)}static \u0275fac=function(i){return new(i||t)(We(Ae),We(H),We(Rk,8))};static \u0275dir=L({type:t,selectors:[["input","formControlName","",3,"type","checkbox",3,"ngNoCva",""],["textarea","formControlName","",3,"ngNoCva",""],["input","formControl","",3,"type","checkbox",3,"ngNoCva",""],["textarea","formControl","",3,"ngNoCva",""],["input","ngModel","",3,"type","checkbox",3,"ngNoCva",""],["textarea","ngModel","",3,"ngNoCva",""],["","ngDefaultControl",""]],hostBindings:function(i,r){i&1&&me("input",function(a){return r._handleInput(a.target.value)})("blur",function(){return r.onTouched()})("compositionstart",function(){return r._compositionStart()})("compositionend",function(a){return r._compositionEnd(a.target.value)})},standalone:!1,features:[Qe([Ak]),Ie]})}return t})();function Lf(t){return t==null||Vf(t)===0}function Vf(t){return t==null?null:Array.isArray(t)||typeof t=="string"?t.length:t instanceof Set?t.size:null}var jf=new g(""),WC=new g(""),Ok=/^(?=.{1,254}$)(?=.{1,64}@)[a-zA-Z0-9!#$%&'*+/=?^_`{|}~-]+(?:\.[a-zA-Z0-9!#$%&'*+/=?^_`{|}~-]+)*@[a-zA-Z0-9](?:[a-zA-Z0-9-]{0,61}[a-zA-Z0-9])?(?:\.[a-zA-Z0-9](?:[a-zA-Z0-9-]{0,61}[a-zA-Z0-9])?)*$/,Yr=class{static min(n){return Fk(n)}static max(n){return Pk(n)}static required(n){return qC(n)}static requiredTrue(n){return Lk(n)}static email(n){return Vk(n)}static minLength(n){return jk(n)}static maxLength(n){return Bk(n)}static pattern(n){return Hk(n)}static nullValidator(n){return Ll()}static compose(n){return JC(n)}static composeAsync(n){return ex(n)}};function Fk(t){return n=>{if(n.value==null||t==null)return null;let e=parseFloat(n.value);return!isNaN(e)&&e<t?{min:{min:t,actual:n.value}}:null}}function Pk(t){return n=>{if(n.value==null||t==null)return null;let e=parseFloat(n.value);return!isNaN(e)&&e>t?{max:{max:t,actual:n.value}}:null}}function qC(t){return Lf(t.value)?{required:!0}:null}function Lk(t){return t.value===!0?null:{required:!0}}function Vk(t){return Lf(t.value)||Ok.test(t.value)?null:{email:!0}}function jk(t){return n=>{let e=n.value?.length??Vf(n.value);return e===null||e===0?null:e<t?{minlength:{requiredLength:t,actualLength:e}}:null}}function Bk(t){return n=>{let e=n.value?.length??Vf(n.value);return e!==null&&e>t?{maxlength:{requiredLength:t,actualLength:e}}:null}}function Hk(t){if(!t)return Ll;let n,e;return typeof t=="string"?(e="",t.charAt(0)!=="^"&&(e+="^"),e+=t,t.charAt(t.length-1)!=="$"&&(e+="$"),n=new RegExp(e)):(e=t.toString(),n=t),i=>{if(Lf(i.value))return null;let r=i.value;return n.test(r)?null:{pattern:{requiredPattern:e,actualValue:r}}}}function Ll(t){return null}function YC(t){return t!=null}function KC(t){return Hi(t)?kt(t):t}function ZC(t){let n={};return t.forEach(e=>{n=e!=null?E(E({},n),e):n}),Object.keys(n).length===0?null:n}function XC(t,n){return n.map(e=>e(t))}function zk(t){return!t.validate}function QC(t){return t.map(n=>zk(n)?n:e=>n.validate(e))}function JC(t){if(!t)return null;let n=t.filter(YC);return n.length==0?null:function(e){return ZC(XC(e,n))}}function Bf(t){return t!=null?JC(QC(t)):null}function ex(t){if(!t)return null;let n=t.filter(YC);return n.length==0?null:function(e){let i=XC(e,n).map(KC);return mo(i).pipe(fe(ZC))}}function Hf(t){return t!=null?ex(QC(t)):null}function VC(t,n){return t===null?[n]:Array.isArray(t)?[...t,n]:[t,n]}function tx(t){return t._rawValidators}function nx(t){return t._rawAsyncValidators}function Of(t){return t?Array.isArray(t)?t:[t]:[]}function Vl(t,n){return Array.isArray(t)?t.includes(n):t===n}function jC(t,n){let e=Of(n);return Of(t).forEach(r=>{Vl(e,r)||e.push(r)}),e}function BC(t,n){return Of(n).filter(e=>!Vl(t,e))}var jl=class{get value(){return this.control?this.control.value:null}get valid(){return this.control?this.control.valid:null}get invalid(){return this.control?this.control.invalid:null}get pending(){return this.control?this.control.pending:null}get disabled(){return this.control?this.control.disabled:null}get enabled(){return this.control?this.control.enabled:null}get errors(){return this.control?this.control.errors:null}get pristine(){return this.control?this.control.pristine:null}get dirty(){return this.control?this.control.dirty:null}get touched(){return this.control?this.control.touched:null}get status(){return this.control?this.control.status:null}get untouched(){return this.control?this.control.untouched:null}get statusChanges(){return this.control?this.control.statusChanges:null}get valueChanges(){return this.control?this.control.valueChanges:null}get path(){return null}_composedValidatorFn;_composedAsyncValidatorFn;_rawValidators=[];_rawAsyncValidators=[];_setValidators(n){this._rawValidators=n||[],this._composedValidatorFn=Bf(this._rawValidators)}_setAsyncValidators(n){this._rawAsyncValidators=n||[],this._composedAsyncValidatorFn=Hf(this._rawAsyncValidators)}get validator(){return this._composedValidatorFn||null}get asyncValidator(){return this._composedAsyncValidatorFn||null}_onDestroyCallbacks=[];_registerOnDestroy(n){this._onDestroyCallbacks.push(n)}_invokeOnDestroyCallbacks(){this._onDestroyCallbacks.forEach(n=>n()),this._onDestroyCallbacks=[]}reset(n=void 0){this.control?.reset(n)}hasError(n,e){return this.control?this.control.hasError(n,e):!1}getError(n,e){return this.control?this.control.getError(n,e):null}},Kr=class extends jl{name;get formDirective(){return null}get path(){return null}};var Ea="VALID",Pl="INVALID",Wr="PENDING",Sa="DISABLED",ai=class{},Bl=class extends ai{value;source;constructor(n,e){super(),this.value=n,this.source=e}},Ia=class extends ai{pristine;source;constructor(n,e){super(),this.pristine=n,this.source=e}},Ma=class extends ai{touched;source;constructor(n,e){super(),this.touched=n,this.source=e}},qr=class extends ai{status;source;constructor(n,e){super(),this.status=n,this.source=e}},Hl=class extends ai{source;constructor(n){super(),this.source=n}},Zr=class extends ai{source;constructor(n){super(),this.source=n}};function ix(t){return(Wl(t)?t.validators:t)||null}function Uk(t){return Array.isArray(t)?Bf(t):t||null}function rx(t,n){return(Wl(n)?n.asyncValidators:t)||null}function $k(t){return Array.isArray(t)?Hf(t):t||null}function Wl(t){return t!=null&&!Array.isArray(t)&&typeof t=="object"}function Gk(t,n,e){let i=t.controls;if(!(n?Object.keys(i):i).length)throw new _(1e3,"");if(!ox(i,e))throw new _(1001,"")}function Wk(t,n,e){t._forEachChild((i,r)=>{if(e[r]===void 0)throw new _(-1002,"")})}var qk=Symbol();var zl=class{_pendingDirty=!1;_hasOwnPendingAsyncValidator=null;_pendingTouched=!1;_onCollectionChange=()=>{};_updateOn;_hasRequired=be(!1);_parent=null;_asyncValidationSubscription;_composedValidatorFn;_composedAsyncValidatorFn;_rawValidators;_rawAsyncValidators;value;constructor(n,e){this[qk]=!0,this._assignValidators(n),this._assignAsyncValidators(e)}get validator(){return this._composedValidatorFn}set validator(n){this._rawValidators=this._composedValidatorFn=n,this._updateHasRequiredValidator()}get asyncValidator(){return this._composedAsyncValidatorFn}set asyncValidator(n){this._rawAsyncValidators=this._composedAsyncValidatorFn=n}get parent(){return this._parent}get status(){return Ce(this.statusReactive)}set status(n){Ce(()=>this.statusReactive.set(n))}_status=Je(()=>this.statusReactive());statusReactive=be(void 0);get valid(){return this.status===Ea}get invalid(){return this.status===Pl}get pending(){return this.status===Wr}get disabled(){return this.status===Sa}get enabled(){return this.status!==Sa}get errors(){return Ce(this.errorsReactive)}set errors(n){Ce(()=>this.errorsReactive.set(n))}_errors=Je(()=>this.errorsReactive());errorsReactive=be(null);get pristine(){return Ce(this.pristineReactive)}set pristine(n){Ce(()=>this.pristineReactive.set(n))}_pristine=Je(()=>this.pristineReactive());pristineReactive=be(!0);get dirty(){return!this.pristine}get touched(){return Ce(this.touchedReactive)}set touched(n){Ce(()=>this.touchedReactive.set(n))}_touched=Je(()=>this.touchedReactive());touchedReactive=be(!1);get untouched(){return!this.touched}_events=new x;events=this._events.asObservable();valueChanges;statusChanges;get updateOn(){return this._updateOn?this._updateOn:this.parent?this.parent.updateOn:"change"}setValidators(n){this._assignValidators(n)}setAsyncValidators(n){this._assignAsyncValidators(n)}addValidators(n){this.setValidators(jC(n,this._rawValidators))}addAsyncValidators(n){this.setAsyncValidators(jC(n,this._rawAsyncValidators))}removeValidators(n){this.setValidators(BC(n,this._rawValidators))}removeAsyncValidators(n){this.setAsyncValidators(BC(n,this._rawAsyncValidators))}hasValidator(n){return Vl(this._rawValidators,n)}hasAsyncValidator(n){return Vl(this._rawAsyncValidators,n)}clearValidators(){this.validator=null}clearAsyncValidators(){this.asyncValidator=null}markAsTouched(n={}){let e=this.touched===!1;this.touched=!0;let i=n.sourceControl??this;n.onlySelf||this._parent?.markAsTouched(te(E({},n),{sourceControl:i})),e&&n.emitEvent!==!1&&this._events.next(new Ma(!0,i))}markAllAsDirty(n={}){this.markAsDirty({onlySelf:!0,emitEvent:n.emitEvent,sourceControl:this}),this._forEachChild(e=>e.markAllAsDirty(n))}markAllAsTouched(n={}){this.markAsTouched({onlySelf:!0,emitEvent:n.emitEvent,sourceControl:this}),this._forEachChild(e=>e.markAllAsTouched(n))}markAsUntouched(n={}){let e=this.touched===!0;this.touched=!1,this._pendingTouched=!1;let i=n.sourceControl??this;this._forEachChild(r=>{r.markAsUntouched({onlySelf:!0,emitEvent:n.emitEvent,sourceControl:i})}),n.onlySelf||this._parent?._updateTouched(n,i),e&&n.emitEvent!==!1&&this._events.next(new Ma(!1,i))}markAsDirty(n={}){let e=this.pristine===!0;this.pristine=!1;let i=n.sourceControl??this;n.onlySelf||this._parent?.markAsDirty(te(E({},n),{sourceControl:i})),e&&n.emitEvent!==!1&&this._events.next(new Ia(!1,i))}markAsPristine(n={}){let e=this.pristine===!1;this.pristine=!0,this._pendingDirty=!1;let i=n.sourceControl??this;this._forEachChild(r=>{r.markAsPristine({onlySelf:!0,emitEvent:n.emitEvent})}),n.onlySelf||this._parent?._updatePristine(n,i),e&&n.emitEvent!==!1&&this._events.next(new Ia(!0,i))}markAsPending(n={}){this.status=Wr;let e=n.sourceControl??this;n.emitEvent!==!1&&(this._events.next(new qr(this.status,e)),this.statusChanges.emit(this.status)),n.onlySelf||this._parent?.markAsPending(te(E({},n),{sourceControl:e}))}disable(n={}){let e=this._parentMarkedDirty(n.onlySelf);this.status=Sa,this.errors=null,this._forEachChild(r=>{r.disable(te(E({},n),{onlySelf:!0}))}),this._updateValue();let i=n.sourceControl??this;n.emitEvent!==!1&&(this._events.next(new Bl(this.value,i)),this._events.next(new qr(this.status,i)),this.valueChanges.emit(this.value),this.statusChanges.emit(this.status)),this._updateAncestors(te(E({},n),{skipPristineCheck:e}),this),this._onDisabledChange.forEach(r=>r(!0))}enable(n={}){let e=this._parentMarkedDirty(n.onlySelf);this.status=Ea,this._forEachChild(i=>{i.enable(te(E({},n),{onlySelf:!0}))}),this.updateValueAndValidity({onlySelf:!0,emitEvent:n.emitEvent}),this._updateAncestors(te(E({},n),{skipPristineCheck:e}),this),this._onDisabledChange.forEach(i=>i(!1))}_updateAncestors(n,e){n.onlySelf||(this._parent?.updateValueAndValidity(n),n.skipPristineCheck||this._parent?._updatePristine({},e),this._parent?._updateTouched({},e))}setParent(n){this._parent=n}getRawValue(){return this.value}updateValueAndValidity(n={}){if(this._setInitialStatus(),this._updateValue(),this.enabled){let i=this._cancelExistingSubscription();this.errors=this._runValidator(),this.status=this._calculateStatus(),(this.status===Ea||this.status===Wr)&&this._runAsyncValidator(i,n.emitEvent)}let e=n.sourceControl??this;n.emitEvent!==!1&&(this._events.next(new Bl(this.value,e)),this._events.next(new qr(this.status,e)),this.valueChanges.emit(this.value),this.statusChanges.emit(this.status)),n.onlySelf||this._parent?.updateValueAndValidity(te(E({},n),{sourceControl:e}))}_updateTreeValidity(n={emitEvent:!0}){this._forEachChild(e=>e._updateTreeValidity(n)),this.updateValueAndValidity({onlySelf:!0,emitEvent:n.emitEvent})}_setInitialStatus(){this.status=this._allControlsDisabled()?Sa:Ea}_runValidator(){return this.validator?this.validator(this):null}_runAsyncValidator(n,e){if(this.asyncValidator){this.status=Wr,this._hasOwnPendingAsyncValidator={emitEvent:e!==!1,shouldHaveEmitted:n!==!1};let i=KC(this.asyncValidator(this));this._asyncValidationSubscription=i.subscribe(r=>{this._hasOwnPendingAsyncValidator=null,this.setErrors(r,{emitEvent:e,shouldHaveEmitted:n})})}}_cancelExistingSubscription(){if(this._asyncValidationSubscription){this._asyncValidationSubscription.unsubscribe();let n=(this._hasOwnPendingAsyncValidator?.emitEvent||this._hasOwnPendingAsyncValidator?.shouldHaveEmitted)??!1;return this._hasOwnPendingAsyncValidator=null,n}return!1}setErrors(n,e={}){this.errors=n,this._updateControlsErrors(e.emitEvent!==!1,this,e.shouldHaveEmitted)}get(n){let e=n;return e==null||(Array.isArray(e)||(e=e.split(".")),e.length===0)?null:e.reduce((i,r)=>i&&i._find(r),this)}getError(n,e){let i=e?this.get(e):this;return i?.errors?i.errors[n]:null}hasError(n,e){return!!this.getError(n,e)}get root(){let n=this;for(;n._parent;)n=n._parent;return n}_updateControlsErrors(n,e,i){this.status=this._calculateStatus(),n&&this.statusChanges.emit(this.status),(n||i)&&this._events.next(new qr(this.status,e)),this._parent&&this._parent._updateControlsErrors(n,e,i)}_initObservables(){this.valueChanges=new _e,this.statusChanges=new _e}_calculateStatus(){return this._allControlsDisabled()?Sa:this.errors?Pl:this._hasOwnPendingAsyncValidator||this._anyControlsHaveStatus(Wr)?Wr:this._anyControlsHaveStatus(Pl)?Pl:Ea}_anyControlsHaveStatus(n){return this._anyControls(e=>e.status===n)}_anyControlsDirty(){return this._anyControls(n=>n.dirty)}_anyControlsTouched(){return this._anyControls(n=>n.touched)}_updatePristine(n,e){let i=!this._anyControlsDirty(),r=this.pristine!==i;this.pristine=i,n.onlySelf||this._parent?._updatePristine(n,e),r&&this._events.next(new Ia(this.pristine,e))}_updateTouched(n={},e){this.touched=this._anyControlsTouched(),this._events.next(new Ma(this.touched,e)),n.onlySelf||this._parent?._updateTouched(n,e)}_onDisabledChange=[];_registerOnCollectionChange(n){this._onCollectionChange=n}_setUpdateStrategy(n){Wl(n)&&n.updateOn!=null&&(this._updateOn=n.updateOn)}_parentMarkedDirty(n){return!n&&!!this._parent?.dirty&&!this._parent._anyControlsDirty()}_find(n){return null}_assignValidators(n){this._rawValidators=Array.isArray(n)?n.slice():n,this._composedValidatorFn=Uk(this._rawValidators),this._updateHasRequiredValidator()}_assignAsyncValidators(n){this._rawAsyncValidators=Array.isArray(n)?n.slice():n,this._composedAsyncValidatorFn=$k(this._rawAsyncValidators)}_updateHasRequiredValidator(){Ce(()=>this._hasRequired.set(this.hasValidator(Yr.required)))}};function ox(t,n){return Object.hasOwn(t,n)}function Yk(t){return t.tagName==="INPUT"||t.tagName==="SELECT"||t.tagName==="TEXTAREA"}function Kk(t,n,e,i){switch(e){case"name":t.setAttribute(n,e,i);break;case"disabled":case"readonly":case"required":i?t.setAttribute(n,e,""):t.removeAttribute(n,e);break;case"max":case"min":case"minLength":case"maxLength":i!==void 0?t.setAttribute(n,e,i.toString()):t.removeAttribute(n,e);break}}var Ff=class{kind;context;control;message;constructor({kind:n,context:e,control:i}){this.kind=n,this.context=e,this.control=i}};var ax=new g("",{factory:()=>Zk}),Zk="always";function HC(t,n,e=!0){let i=()=>{};n?.valueAccessor?.registerOnChange(i),n?.valueAccessor?.registerOnTouched(i),$l(t,n),t&&(n._invokeOnDestroyCallbacks(),t._registerOnCollectionChange(()=>{}))}function Ul(t,n){t.forEach(e=>{e.registerOnValidatorChange&&e.registerOnValidatorChange(n)})}function zf(t,n){let e=tx(t);n.validator!==null?t.setValidators(VC(e,n.validator)):typeof e=="function"&&t.setValidators([e]);let i=nx(t);n.asyncValidator!==null?t.setAsyncValidators(VC(i,n.asyncValidator)):typeof i=="function"&&t.setAsyncValidators([i]);let r=()=>t.updateValueAndValidity();Ul(n._rawValidators,r),Ul(n._rawAsyncValidators,r)}function $l(t,n){let e=!1;if(t!==null){if(n.validator!==null){let r=tx(t);if(Array.isArray(r)&&r.length>0){let o=r.filter(a=>a!==n.validator);o.length!==r.length&&(e=!0,t.setValidators(o))}}if(n.asyncValidator!==null){let r=nx(t);if(Array.isArray(r)&&r.length>0){let o=r.filter(a=>a!==n.asyncValidator);o.length!==r.length&&(e=!0,t.setAsyncValidators(o))}}}let i=()=>{};return Ul(n._rawValidators,i),Ul(n._rawAsyncValidators,i),e}function sx(t,n){t==null,zf(t,n)}function Xk(t,n){return $l(t,n)}function Qk(t){return Object.getPrototypeOf(t.constructor)===Tk}function cx(t,n){t._syncPendingControls(),n.forEach(e=>{let i=e.control;i.updateOn==="submit"&&i._pendingChange&&(e.viewToModelUpdate(i._pendingValue),i._pendingChange=!1)})}function Jk(t,n){if(!n)return null;Array.isArray(n);let e,i,r;return n.forEach(o=>{o.constructor===GC?e=o:Qk(o)?i=o:r=o}),r||i||e||null}function eR(t,n){let e=t.indexOf(n);e>-1&&t.splice(e,1)}var tR=(()=>{class t{_validator=Ll;_onChange;get _enabled(){return this.enabledReactive()}enabledReactive=be(void 0);ngOnChanges(e){if(this.inputName in e){let i=this.normalizeInput(e[this.inputName].currentValue),r=this.enabled(i);this.enabledReactive.set(r),this._validator=r?this.createValidator(i):Ll,this._onChange?.()}}validate(e){return this._validator(e)}registerOnValidatorChange(e){this._onChange=e}enabled(e){return e!=null}static \u0275fac=function(i){return new(i||t)};static \u0275dir=L({type:t,features:[Bt]})}return t})();var nR={provide:jf,useExisting:Et(()=>lx),multi:!0};var lx=(()=>{class t extends tR{required;inputName="required";normalizeInput=he;createValidator=e=>qC;enabled(e){return e}static \u0275fac=(()=>{let e;return function(r){return(e||(e=Mt(t)))(r||t)}})();static \u0275dir=L({type:t,selectors:[["","required","","formControlName","",3,"type","checkbox"],["","required","","formControl","",3,"type","checkbox"],["","required","","ngModel","",3,"type","checkbox"]],hostVars:1,hostBindings:function(i,r){i&2&&we("required",r._enabled?"":null)},inputs:{required:"required"},standalone:!1,features:[Qe([nR]),Ie]})}return t})();var Na=class extends jl{_parent=null;name=null;valueAccessor=null;isCustomControlBased=!1;userOnReset;resetSubscription;set onReset(n){this.userOnReset=n,this.resetSubscription?.unsubscribe(),this.resetSubscription=void 0,this.control&&(this.resetSubscription=this.control.events.subscribe(e=>{e instanceof Zr&&this.control&&this.userOnReset?.(this.control.value)}),this.subscription?.add(this.resetSubscription))}isNativeFormElement=!1;rawValueAccessors;_selectedValueAccessor=null;get selectedValueAccessor(){return this._selectedValueAccessor??=Jk(this,this.rawValueAccessors)}parseErrorsValidator=null;renderer;injector;requiredValidatorViaDi;subscription;customControlBindings=null;pendingCustomValue=void 0;hasPendingCustomValue=!1;constructor(n,e,i){super(),this.injector=n,this.renderer=e,this.rawValueAccessors=i,this.injector?.get(Ne)?.onDestroy(()=>{this.removeParseErrorsValidator(this.control),this.subscription?.unsubscribe()})}setupCustomControl(){this.subscription?.unsubscribe();let n=this.control,e=this.injector?.get(yt);if(!n||!e)return;zf(n,this);let i=e.markForCheck.bind(e);if(this.subscription=new ge,this.subscription.add(()=>this.discardPendingCustomValue(n)),typeof n.registerOnChange=="function"){let r=(o,a)=>{this.discardPendingCustomValue(n),a&&this.viewToModelUpdate(o),i()};n.registerOnChange(r),this.subscription.add(()=>n._unregisterOnChange(r))}this.subscription.add(n.valueChanges.subscribe(i)),this.subscription.add(n.statusChanges.subscribe(i)),this.resetSubscription?.unsubscribe(),this.resetSubscription=void 0,this.userOnReset&&(this.resetSubscription=n.events.subscribe(r=>{r instanceof Zr&&this.control&&this.userOnReset?.(this.control.value)}),this.subscription.add(this.resetSubscription)),this.parseErrorsValidator&&n.addValidators(this.parseErrorsValidator)}ngControlCreate(n){!n.nativeElement.hasAttribute?.("ngNoCva")&&(this.rawValueAccessors&&this.rawValueAccessors.length>0||this.valueAccessor!==null)||!n.customControl||(this.isCustomControlBased=!0,n.listenToCustomControlModel(r=>{let o=this.control;o&&(o._pendingValue=r,o._pendingChange=!0,o._pendingDirty=!0,this.pendingCustomValue=r,this.hasPendingCustomValue=!0,o.updateOn==="change"&&this.updateControlFromCustom(o))}),n.listenToCustomControlOutput("touch",()=>{let r=this.control;r&&(r._pendingTouched=!0,r.updateOn==="blur"&&r._pendingChange&&this.updateControlFromCustom(r),r.updateOn!=="submit"&&r.markAsTouched())}),this.customControlBindings={},this.isNativeFormElement=Yk(n.nativeElement),this.requiredValidatorViaDi=this._rawValidators.find(r=>r instanceof lx))}updateControlFromCustom(n){let e=n._pendingValue;n._pendingChange=!1,this.clearPendingCustomValue(),this.customControlBindings&&(this.customControlBindings.value=e),n._pendingDirty&&n.markAsDirty(),n.setValue(e,{emitModelToViewChange:!1}),this.viewToModelUpdate(n.value)}discardPendingCustomValue(n){this.hasPendingCustomValue&&(this.customControlBindings&&(this.customControlBindings.value=this.pendingCustomValue),this.clearPendingCustomValue(),n._pendingValue=n.value,n._pendingChange=!1,n._pendingDirty=!1)}clearPendingCustomValue(){this.pendingCustomValue=void 0,this.hasPendingCustomValue=!1}ngControlUpdate(n){if(!this.isCustomControlBased)return;let e=this.control,i=this.customControlBindings;if(!e||!i)return;this.hasPendingCustomValue&&!e._pendingChange&&(i.value=this.pendingCustomValue,this.clearPendingCustomValue()),e._status(),e._errors(),Object.is(i.value,e.value)||(this.discardPendingCustomValue(e),i.value=e.value,n.setCustomControlModelInput(e.value)),this.bindControlProperty(n,i,"touched",e.touched),this.bindControlProperty(n,i,"dirty",e.dirty),this.bindControlProperty(n,i,"valid",e.valid),this.bindControlProperty(n,i,"invalid",e.invalid),this.bindControlProperty(n,i,"pending",e.pending),this.bindControlProperty(n,i,"disabled",e.disabled);let r=this.requiredValidatorViaDi;if(r){let a=this.isRequired;n.setInputOnDirectives("required",a,(s,c)=>c!==r&&s!==a)}else this.bindControlProperty(n,i,"required",this.isRequired);let o=e.errors;if(i.errors!==o){i.errors=o;let a=this._convertErrors(o);n.setInputOnDirectives("errors",a)}}get isRequired(){return(this.requiredValidatorViaDi?._enabled||this.control?._hasRequired())??!1}bindControlProperty(n,e,i,r){if(e[i]===r)return;e[i]=r;let o=n.setInputOnDirectives(i,r);this.isNativeFormElement&&!o&&(i==="disabled"||i==="required")&&this.renderer&&Kk(this.renderer,n.nativeElement,i,r)}_convertErrors(n){if(n===null)return[];let e=this.control;return Object.entries(n).map(([i,r])=>new Ff({context:r,kind:i,control:e}))}setParseErrorSource(n){if(n===void 0)return;let e=null,i=Je(()=>{let r=n();return r.length===0?null:r.reduce((o,a)=>(o[a.kind]=a,o),{})});this.parseErrorsValidator=()=>(e=Ce(i),e),Vt(()=>{let r=i();r!==e&&(e=r,this.control?.updateValueAndValidity({emitEvent:!1}),this.injector?.get(yt)?.markForCheck())},{injector:this.injector})}removeParseErrorsValidator(n){this.parseErrorsValidator&&(n?.removeValidators(this.parseErrorsValidator),n?.updateValueAndValidity({emitEvent:!1}))}};var Gl=class extends zl{constructor(n,e,i){super(ix(e),rx(i,e)),this.controls=n,this._initObservables(),this._setUpdateStrategy(e),this._setUpControls(),this.updateValueAndValidity({onlySelf:!0,emitEvent:!!this.asyncValidator})}controls;registerControl(n,e){let i=this._find(n);return i||(this.controls[n]=e,e.setParent(this),e._registerOnCollectionChange(this._onCollectionChange),e)}addControl(n,e,i={}){this.registerControl(n,e),this.updateValueAndValidity({emitEvent:i.emitEvent}),this._onCollectionChange()}removeControl(n,e={}){let i=this._find(n);i&&i._registerOnCollectionChange(()=>{}),delete this.controls[n],this.updateValueAndValidity({emitEvent:e.emitEvent}),this._onCollectionChange()}setControl(n,e,i={}){let r=this._find(n);r&&r._registerOnCollectionChange(()=>{}),delete this.controls[n],e&&this.registerControl(n,e),this.updateValueAndValidity({emitEvent:i.emitEvent}),this._onCollectionChange()}contains(n){return this._find(n)?.enabled===!0}setValue(n,e={}){Ce(()=>{Wk(this,!0,n),Object.keys(n).forEach(i=>{Gk(this,!0,i),this.controls[i].setValue(n[i],{onlySelf:!0,emitEvent:e.emitEvent})}),this.updateValueAndValidity(e)})}patchValue(n,e={}){n!=null&&(Object.keys(n).forEach(i=>{let r=this._find(i);r&&r.patchValue(n[i],{onlySelf:!0,emitEvent:e.emitEvent})}),this.updateValueAndValidity(e))}reset(n={},e={}){this._forEachChild((i,r)=>{i.reset(n?n[r]:null,te(E({},e),{onlySelf:!0}))}),this._updatePristine(e,this),this._updateTouched(e,this),this.updateValueAndValidity(e),e?.emitEvent!==!1&&this._events.next(new Zr(this))}getRawValue(){return this._reduceChildren({},(n,e,i)=>(n[i]=e.getRawValue(),n))}_syncPendingControls(){let n=this._reduceChildren(!1,(e,i)=>i._syncPendingControls()?!0:e);return n&&this.updateValueAndValidity({onlySelf:!0}),n}_forEachChild(n){Object.keys(this.controls).forEach(e=>{let i=this.controls[e];i&&n(i,e)})}_setUpControls(){this._forEachChild(n=>{n.setParent(this),n._registerOnCollectionChange(this._onCollectionChange)})}_updateValue(){this.value=this._reduceValue()}_anyControls(n){for(let[e,i]of Object.entries(this.controls))if(this.contains(e)&&n(i))return!0;return!1}_reduceValue(){let n={};return this._reduceChildren(n,(e,i,r)=>((i.enabled||this.disabled)&&(e[r]=i.value),e))}_reduceChildren(n,e){let i=n;return this._forEachChild((r,o)=>{i=e(i,r,o)}),i}_allControlsDisabled(){for(let n of Object.keys(this.controls))if(this.controls[n].enabled)return!1;return Object.keys(this.controls).length>0||this.disabled}_find(n){return ox(this.controls,n)?this.controls[n]:null}};var iR={provide:Kr,useExisting:Et(()=>ql)},Da=Promise.resolve(),ql=(()=>{class t extends Kr{callSetDisabledState;get submitted(){return Ce(this.submittedReactive)}_submitted=Je(()=>this.submittedReactive());submittedReactive=be(!1);_directives=new Set;form;ngSubmit=new _e;options;constructor(e,i,r){super(),this.callSetDisabledState=r,this.form=new Gl({},Bf(e),Hf(i))}ngAfterViewInit(){this._setUpdateStrategy()}get formDirective(){return this}get control(){return this.form}get path(){return[]}get controls(){return this.form.controls}addControl(e){Da.then(()=>{let i=this._findContainer(e.path);e.control=i.registerControl(e.name,e.control),e._setupWithForm(this.callSetDisabledState),e.control.updateValueAndValidity({emitEvent:!1}),this._directives.add(e)})}getControl(e){return this.form.get(e.path)}removeControl(e){Da.then(()=>{this._findContainer(e.path)?.removeControl(e.name),this._directives.delete(e)})}addFormGroup(e){Da.then(()=>{let i=this._findContainer(e.path),r=new Gl({});sx(r,e),i.registerControl(e.name,r),r.updateValueAndValidity({emitEvent:!1})})}removeFormGroup(e){Da.then(()=>{this._findContainer(e.path)?.removeControl?.(e.name)})}getFormGroup(e){return this.form.get(e.path)}updateModel(e,i){Da.then(()=>{this.form.get(e.path).setValue(i)})}setValue(e){this.control.setValue(e)}onSubmit(e){return this.submittedReactive.set(!0),cx(this.form,this._directives),this.ngSubmit.emit(e),this.form._events.next(new Hl(this.control)),e?.target?.method==="dialog"}onReset(){this.resetForm()}resetForm(e=void 0){this.form.reset(e),this.submittedReactive.set(!1)}_setUpdateStrategy(){this.options&&this.options.updateOn!=null&&(this.form._updateOn=this.options.updateOn)}_findContainer(e){return e.pop(),e.length?this.form.get(e):this.form}static \u0275fac=function(i){return new(i||t)(We(jf,10),We(WC,10),We(ax,8))};static \u0275dir=L({type:t,selectors:[["form",3,"ngNoForm","",3,"formGroup","",3,"formArray",""],["ng-form"],["","ngForm",""]],hostBindings:function(i,r){i&1&&me("submit",function(a){return r.onSubmit(a)})("reset",function(){return r.onReset()})},inputs:{options:[0,"ngFormOptions","options"]},outputs:{ngSubmit:"ngSubmit"},exportAs:["ngForm"],standalone:!1,features:[Qe([iR]),Ie]})}return t})();function zC(t,n){let e=t.indexOf(n);e>-1&&t.splice(e,1)}function UC(t){return typeof t=="object"&&t!==null&&Object.keys(t).length===2&&"value"in t&&"disabled"in t}var rR=class extends zl{defaultValue=null;_onChange=[];_pendingValue;_pendingChange=!1;constructor(n=null,e,i){super(ix(e),rx(i,e)),this._applyFormState(n),this._setUpdateStrategy(e),this._initObservables(),this.updateValueAndValidity({onlySelf:!0,emitEvent:!!this.asyncValidator}),Wl(e)&&(e.nonNullable||e.initialValueIsDefault)&&(UC(n)?this.defaultValue=n.value:this.defaultValue=n)}setValue(n,e={}){Ce(()=>{this.value=this._pendingValue=n,this._onChange.length&&e.emitModelToViewChange!==!1&&this._onChange.forEach(i=>i(this.value,e.emitViewToModelChange!==!1)),this.updateValueAndValidity(e)})}patchValue(n,e={}){this.setValue(n,e)}reset(n=this.defaultValue,e={}){this._applyFormState(n),this.markAsPristine(e),this.markAsUntouched(e),this.setValue(this.value,e),e.overwriteDefaultValue&&(this.defaultValue=this.value),this._pendingChange=!1,e?.emitEvent!==!1&&this._events.next(new Zr(this))}_updateValue(){}_anyControls(n){return!1}_allControlsDisabled(){return this.disabled}registerOnChange(n){this._onChange.push(n)}_unregisterOnChange(n){zC(this._onChange,n)}registerOnDisabledChange(n){this._onDisabledChange.push(n)}_unregisterOnDisabledChange(n){zC(this._onDisabledChange,n)}_forEachChild(n){}_syncPendingControls(){return this.updateOn==="submit"&&(this._pendingDirty&&this.markAsDirty(),this._pendingTouched&&this.markAsTouched(),this._pendingChange)?(this.setValue(this._pendingValue,{onlySelf:!0,emitModelToViewChange:!1}),!0):!1}_applyFormState(n){UC(n)?(this.value=this._pendingValue=n.value,n.disabled?this.disable({onlySelf:!0,emitEvent:!1}):this.enable({onlySelf:!0,emitEvent:!1})):this.value=this._pendingValue=n}};var oR=t=>t instanceof rR;var aR=(()=>{class t extends Kr{callSetDisabledState;get submitted(){return Ce(this._submittedReactive)}set submitted(e){this._submittedReactive.set(e)}_submitted=Je(()=>this._submittedReactive());_submittedReactive=be(!1);_oldForm;_onCollectionChange=()=>this._updateDomValue();directives=[];constructor(e,i,r){super(),this.callSetDisabledState=r,this._setValidators(e),this._setAsyncValidators(i)}ngOnChanges(e){this.onChanges(e)}ngOnDestroy(){this.onDestroy()}onChanges(e){if(!this.form)throw new _(1052,!1);Object.hasOwn(e,"form")&&(this._updateValidators(),this._updateDomValue(),this._updateRegistrations(),this._oldForm=this.form)}onDestroy(){this.form&&($l(this.form,this),this.form._onCollectionChange===this._onCollectionChange&&this.form._registerOnCollectionChange(()=>{}))}get formDirective(){return this}get path(){return[]}addControl(e){let i=this.form.get(e.path);if(!i)throw new _(-1055,!1);return e._setupWithForm(i,this.callSetDisabledState),i.updateValueAndValidity({emitEvent:!1}),this.directives.push(e),i}getControl(e){return this.form.get(e.path)}removeControl(e){HC(e.control||null,e,!1),eR(this.directives,e)}addFormGroup(e){this._setUpFormContainer(e)}removeFormGroup(e){this._cleanUpFormContainer(e)}getFormGroup(e){return this.form.get(e.path)}getFormArray(e){return this.form.get(e.path)}addFormArray(e){this._setUpFormContainer(e)}removeFormArray(e){this._cleanUpFormContainer(e)}updateModel(e,i){this.form.get(e.path).setValue(i)}onReset(){this.resetForm()}resetForm(e=void 0,i={}){this.form.reset(e,i),this._submittedReactive.set(!1)}onSubmit(e){return this.submitted=!0,cx(this.form,this.directives),this.ngSubmit.emit(e),this.form._events.next(new Hl(this.control)),e?.target?.method==="dialog"}_updateDomValue(){this.directives.forEach(e=>{let i=e.control,r=this.form.get(e.path);i!==r&&(HC(i||null,e),oR(r)&&e._setupWithForm(r,this.callSetDisabledState))}),this.form._updateTreeValidity({emitEvent:!1})}_setUpFormContainer(e){let i=this.form.get(e.path);sx(i,e),i.updateValueAndValidity({emitEvent:!1})}_cleanUpFormContainer(e){let i=this.form?.get(e.path);i&&Xk(i,e)&&i.updateValueAndValidity({emitEvent:!1})}_updateRegistrations(){this.form._registerOnCollectionChange(this._onCollectionChange),this._oldForm?._registerOnCollectionChange(()=>{})}_updateValidators(){zf(this.form,this),this._oldForm&&$l(this._oldForm,this)}static \u0275fac=function(i){return new(i||t)(We(jf,10),We(WC,10),We(ax,8))};static \u0275dir=L({type:t,features:[Ie,Bt]})}return t})(),sR={provide:Kr,useExisting:Et(()=>Yl)},Yl=(()=>{class t extends aR{form=null;ngSubmit=new _e;get control(){return this.form}static \u0275fac=(()=>{let e;return function(r){return(e||(e=Mt(t)))(r||t)}})();static \u0275dir=L({type:t,selectors:[["","formGroup",""]],hostBindings:function(i,r){i&1&&me("submit",function(a){return r.onSubmit(a)})("reset",function(){return r.onReset()})},inputs:{form:[0,"formGroup","form"]},outputs:{ngSubmit:"ngSubmit"},exportAs:["ngForm"],standalone:!1,features:[Qe([sR]),Ie]})}return t})();var ux=Symbol("FIELD_TREE");var mx=Symbol("IS_ASYNC_VALIDATION_RESOURCE"),dx=class{reducer;create;brand;[mx];constructor(n,e){this.reducer=n,this.create=e}};function Ta(t){return typeof t=="function"&&t[ux]===!0}var px=new g("");var Kl=(()=>{class t{isErrorState(e,i){return!!(e&&e.invalid&&(e.touched||i&&i.submitted))}isSignalErrorState(e){if(!e)return!1;let i=e().invalid(),r=e().touched();return i&&r}static \u0275fac=function(i){return new(i||t)};static \u0275prov=R({token:t,factory:t.\u0275fac})}return t})();var Zl=class{_defaultMatcher;_parentFormGroup;_parentForm;_stateChanges;errorState=!1;matcher;ngControl;formField;constructor(n,e,i,r,o){this._defaultMatcher=n,this._parentFormGroup=i,this._parentForm=r,this._stateChanges=o,e?Dt(e.field)&&!e.updateValueAndValidity?(this.formField=e,this.ngControl=null):(this.formField=null,this.ngControl=e):this.ngControl=this.formField=null}updateErrorState(){let n=this.errorState,e=this._getCurrentErrorState(this.matcher||this._defaultMatcher);e!==n&&(this.errorState=e,this._stateChanges.next())}_getCurrentErrorState(n){if(this.formField&&n?.isSignalErrorState)return n.isSignalErrorState(this.formField.field())??!1;let e=this._parentFormGroup||this._parentForm,i=this.ngControl?this.ngControl.control:null;return n?.isErrorState(i,e)??!1}};var Uf=class{_box;_destroyed=new x;_resizeSubject=new x;_resizeObserver;_elementObservables=new Map;constructor(n){this._box=n,typeof ResizeObserver<"u"&&(this._resizeObserver=new ResizeObserver(e=>this._resizeSubject.next(e)))}observe(n){return this._elementObservables.has(n)||this._elementObservables.set(n,new $(e=>{let i=this._resizeSubject.subscribe(e);return this._resizeObserver?.observe(n,{box:this._box}),()=>{this._resizeObserver?.unobserve(n),i.unsubscribe(),this._elementObservables.delete(n)}}).pipe(fe(e=>e.filter(i=>i.target===n)),st(e=>e.length>0),Es({bufferSize:1,refCount:!0}),ve(this._destroyed))),this._elementObservables.get(n)}destroy(){this._destroyed.next(),this._destroyed.complete(),this._resizeSubject.complete(),this._elementObservables.clear()}},fx=(()=>{class t{_cleanupErrorListener;_observers=new Map;_ngZone=m(k);constructor(){typeof ResizeObserver<"u"}ngOnDestroy(){for(let[,e]of this._observers)e.destroy();this._observers.clear(),this._cleanupErrorListener?.()}observe(e,i){let r=i?.box||"content-box";return this._observers.has(r)||this._observers.set(r,new Uf(r)),this._observers.get(r).observe(e)}static \u0275fac=function(i){return new(i||t)};static \u0275prov=R({token:t,factory:t.\u0275fac})}return t})();var Aa=(()=>{class t{static \u0275fac=function(i){return new(i||t)};static \u0275dir=L({type:t,selectors:[["mat-label"]]})}return t})(),cR=new g("MatError");var $f=(()=>{class t{align="start";id=m(_t).getId("mat-mdc-hint-");static \u0275fac=function(i){return new(i||t)};static \u0275dir=L({type:t,selectors:[["mat-hint"]],hostAttrs:[1,"mat-mdc-form-field-hint","mat-mdc-form-field-bottom-align"],hostVars:4,hostBindings:function(i,r){i&2&&(hn("id",r.id),we("align",null),ae("mat-mdc-form-field-hint-end",r.align==="end"))},inputs:{align:"align",id:"id"}})}return t})(),wx=new g("MatPrefix"),Gf=(()=>{class t{set _isTextSelector(e){this._isText=!0}_isText=!1;static \u0275fac=function(i){return new(i||t)};static \u0275dir=L({type:t,selectors:[["","matPrefix",""],["","matIconPrefix",""],["","matTextPrefix",""]],inputs:{_isTextSelector:[0,"matTextPrefix","_isTextSelector"]},features:[Qe([{provide:wx,useExisting:t}])]})}return t})(),Cx=new g("MatSuffix"),Wf=(()=>{class t{set _isTextSelector(e){this._isText=!0}_isText=!1;static \u0275fac=function(i){return new(i||t)};static \u0275dir=L({type:t,selectors:[["","matSuffix",""],["","matIconSuffix",""],["","matTextSuffix",""]],inputs:{_isTextSelector:[0,"matTextSuffix","_isTextSelector"]},features:[Qe([{provide:Cx,useExisting:t}])]})}return t})(),xx=new g("FloatingLabelParent"),hx=(()=>{class t{_elementRef=m(H);get floating(){return this._floating}set floating(e){this._floating=e,this.monitorResize&&this._handleResize()}_floating=!1;get monitorResize(){return this._monitorResize}set monitorResize(e){this._monitorResize=e,this._monitorResize?this._subscribeToResize():this._resizeSubscription.unsubscribe()}_monitorResize=!1;_resizeObserver=m(fx);_ngZone=m(k);_parent=m(xx);_resizeSubscription=new ge;ngOnDestroy(){this._resizeSubscription.unsubscribe()}getWidth(){return lR(this._elementRef.nativeElement)}get element(){return this._elementRef.nativeElement}_handleResize(){setTimeout(()=>this._parent._handleLabelResized())}_subscribeToResize(){this._resizeSubscription.unsubscribe(),this._ngZone.runOutsideAngular(()=>{this._resizeSubscription=this._resizeObserver.observe(this._elementRef.nativeElement,{box:"border-box"}).subscribe(()=>this._handleResize())})}static \u0275fac=function(i){return new(i||t)};static \u0275dir=L({type:t,selectors:[["label","matFormFieldFloatingLabel",""]],hostAttrs:[1,"mdc-floating-label","mat-mdc-floating-label"],hostVars:2,hostBindings:function(i,r){i&2&&ae("mdc-floating-label--float-above",r.floating)},inputs:{floating:"floating",monitorResize:"monitorResize"}})}return t})();function lR(t){let n=t;if(n.offsetParent!==null)return n.scrollWidth;let e=n.cloneNode(!0);e.style.setProperty("position","absolute"),e.style.setProperty("transform","translate(-9999px, -9999px)"),document.documentElement.appendChild(e);let i=e.scrollWidth;return e.remove(),i}var gx="mdc-line-ripple--active",Xl="mdc-line-ripple--deactivating",vx=(()=>{class t{_elementRef=m(H);_cleanupTransitionEnd;constructor(){let e=m(k),i=m(Ae);e.runOutsideAngular(()=>{this._cleanupTransitionEnd=i.listen(this._elementRef.nativeElement,"transitionend",this._handleTransitionEnd)})}activate(){let e=this._elementRef.nativeElement.classList;e.remove(Xl),e.add(gx)}deactivate(){this._elementRef.nativeElement.classList.add(Xl)}_handleTransitionEnd=e=>{let i=this._elementRef.nativeElement.classList,r=i.contains(Xl);e.propertyName==="opacity"&&r&&i.remove(gx,Xl)};ngOnDestroy(){this._cleanupTransitionEnd()}static \u0275fac=function(i){return new(i||t)};static \u0275dir=L({type:t,selectors:[["div","matFormFieldLineRipple",""]],hostAttrs:[1,"mdc-line-ripple"]})}return t})(),yx=(()=>{class t{_elementRef=m(H);_ngZone=m(k);open=!1;_notch;ngAfterViewInit(){let e=this._elementRef.nativeElement,i=e.querySelector(".mdc-floating-label");i?(e.classList.add("mdc-notched-outline--upgraded"),typeof requestAnimationFrame=="function"&&(i.style.transitionDuration="0s",this._ngZone.runOutsideAngular(()=>{requestAnimationFrame(()=>i.style.transitionDuration="")}))):e.classList.add("mdc-notched-outline--no-label")}_setNotchWidth(e){let i=this._notch.nativeElement;!this.open||!e?i.style.width="":i.style.width=`calc(${e}px * var(--mat-mdc-form-field-floating-label-scale, 0.75) + 9px)`}_setMaxWidth(e){this._notch.nativeElement.style.setProperty("--mat-form-field-notch-max-width",`calc(100% - ${e}px)`)}static \u0275fac=function(i){return new(i||t)};static \u0275cmp=(function(){let e=["notch"];return Q({type:t,selectors:[["div","matFormFieldNotchedOutline",""]],viewQuery:function(o,a){if(o&1&&Ut(e,5),o&2){let s;J(s=ee())&&(a._notch=s.first)}},hostAttrs:[1,"mdc-notched-outline"],hostVars:2,hostBindings:function(o,a){o&2&&ae("mdc-notched-outline--notched",a.open)},inputs:{open:[0,"matFormFieldNotchedOutlineOpen","open"]},ngContentSelectors:["*"],decls:5,vars:0,consts:[["notch",""],[1,"mat-mdc-notch-piece","mdc-notched-outline__leading"],[1,"mat-mdc-notch-piece","mdc-notched-outline__notch"],[1,"mat-mdc-notch-piece","mdc-notched-outline__trailing"]],template:function(o,a){o&1&&(Xe(),zt(0,"div",1),Ze(1,"div",2,0),re(3),nt(),zt(4,"div",3))},encapsulation:2})})()}return t})(),qf=(()=>{class t{id;ngField=null;ngControl=null;focused=!1;empty=!1;shouldLabelFloat=!1;required=!1;disabled=!1;errorState=!1;controlType;autofilled;userAriaDescribedBy;disableAutomaticLabeling;describedByIds;stateChanges=null;value;static \u0275fac=function(i){return new(i||t)};static \u0275dir=L({type:t})}return t})();var Yf=new g("MatFormField"),dR=new g("MAT_FORM_FIELD_DEFAULT_OPTIONS"),bx="fill",uR="auto",_x="fixed",mR="translateY(-50%)",Ql=(()=>{class t{_elementRef=m(H);_changeDetectorRef=m(yt);_platform=m(pe);_idGenerator=m(_t);_ngZone=m(k);_defaults=m(dR,{optional:!0});_currentDirection;_unwrapMaybeSignal(e){return Dt(e)?e():e}_textField;_iconPrefixContainer;_textPrefixContainer;_iconSuffixContainer;_textSuffixContainer;_floatingLabel;_notchedOutline;_lineRipple;_iconPrefixContainerSignal=ia("iconPrefixContainer");_textPrefixContainerSignal=ia("textPrefixContainer");_iconSuffixContainerSignal=ia("iconSuffixContainer");_textSuffixContainerSignal=ia("textSuffixContainer");_prefixSuffixContainers=Je(()=>[this._iconPrefixContainerSignal(),this._textPrefixContainerSignal(),this._iconSuffixContainerSignal(),this._textSuffixContainerSignal()].map(e=>e?.nativeElement).filter(e=>e!==void 0));_formFieldControl;_prefixChildren;_suffixChildren;_errorChildren;_hintChildren;_labelChild=yw(Aa);get hideRequiredMarker(){return this._hideRequiredMarker}set hideRequiredMarker(e){this._hideRequiredMarker=Fn(e)}_hideRequiredMarker=!1;color="primary";get floatLabel(){return this._floatLabel||this._defaults?.floatLabel||uR}set floatLabel(e){e!==this._floatLabel&&(this._floatLabel=e,this._changeDetectorRef.markForCheck())}_floatLabel;get appearance(){return this._appearanceSignal()}set appearance(e){let i=e||this._defaults?.appearance||bx;this._appearanceSignal.set(i)}_appearanceSignal=be(bx);get subscriptSizing(){return this._subscriptSizing||this._defaults?.subscriptSizing||_x}set subscriptSizing(e){this._subscriptSizing=e||this._defaults?.subscriptSizing||_x}_subscriptSizing=null;get hintLabel(){return this._hintLabel}set hintLabel(e){this._hintLabel=e,this._processHints()}_hintLabel="";_hasIconPrefix=!1;_hasTextPrefix=!1;_hasIconSuffix=!1;_hasTextSuffix=!1;_labelId=this._idGenerator.getId("mat-mdc-form-field-label-");_hintLabelId=this._idGenerator.getId("mat-mdc-hint-");_describedByIds;get _control(){return this._explicitFormFieldControl||this._formFieldControl}set _control(e){this._explicitFormFieldControl=e}_destroyed=new x;_isFocused=null;_explicitFormFieldControl;_previousControl=null;_previousControlValidatorFn=null;_stateChanges;_valueChanges;_describedByChanges;_outlineLabelOffsetResizeObserver=null;_animationsDisabled=wt();constructor(){let e=this._defaults,i=m(Pn);e&&(e.appearance&&(this.appearance=e.appearance),this._hideRequiredMarker=!!e?.hideRequiredMarker,e.color&&(this.color=e.color)),Vt(()=>this._currentDirection=i.valueSignal()),this._syncOutlineLabelOffset()}ngAfterViewInit(){this._updateFocusState(),this._animationsDisabled||this._ngZone.runOutsideAngular(()=>{setTimeout(()=>{this._elementRef.nativeElement.classList.add("mat-form-field-animations-enabled")},300)}),this._changeDetectorRef.detectChanges()}ngAfterContentInit(){this._assertFormFieldControl(),this._initializeSubscript(),this._initializePrefixAndSuffix()}ngAfterContentChecked(){this._assertFormFieldControl(),this._control!==this._previousControl&&(this._initializeControl(this._previousControl),this._control.ngControl&&this._control.ngControl.control&&(this._previousControlValidatorFn=Ta(this._control.ngField)?null:this._control.ngControl.control.validator),this._previousControl=this._control,this._changeDetectorRef.markForCheck()),this._control.ngControl&&this._control.ngControl.control&&!Ta(this._control.ngField)&&this._control.ngControl.control.validator!==this._previousControlValidatorFn&&this._changeDetectorRef.markForCheck()}ngOnDestroy(){this._outlineLabelOffsetResizeObserver?.disconnect(),this._stateChanges?.unsubscribe(),this._valueChanges?.unsubscribe(),this._describedByChanges?.unsubscribe(),this._destroyed.next(),this._destroyed.complete()}getLabelId=Je(()=>this._hasFloatingLabel()?this._labelId:null);getConnectedOverlayOrigin(){return this._textField||this._elementRef}_animateAndLockLabel(){this._hasFloatingLabel()&&(this.floatLabel="always")}_initializeControl(e){let i=this._control,r="mat-mdc-form-field-type-";e&&this._elementRef.nativeElement.classList.remove(r+e.controlType),i.controlType&&this._elementRef.nativeElement.classList.add(r+i.controlType),this._stateChanges?.unsubscribe(),this._stateChanges=i.stateChanges?.subscribe(()=>{this._updateFocusState(),this._changeDetectorRef.markForCheck()}),this._describedByChanges?.unsubscribe(),this._describedByChanges=i.stateChanges?.pipe(Yt([void 0,void 0]),fe(()=>[this._unwrapMaybeSignal(i.errorState),i.userAriaDescribedBy]),xs(),st(([[o,a],[s,c]])=>o!==s||a!==c)).subscribe(()=>this._syncDescribedByIds()),this._valueChanges?.unsubscribe(),i.ngControl&&i.ngControl.valueChanges&&!Ta(i.ngField)&&(this._valueChanges=i.ngControl.valueChanges.pipe(ve(this._destroyed)).subscribe(()=>this._changeDetectorRef.markForCheck()))}_checkPrefixAndSuffixTypes(){this._hasIconPrefix=!!this._prefixChildren.find(e=>!e._isText),this._hasTextPrefix=!!this._prefixChildren.find(e=>e._isText),this._hasIconSuffix=!!this._suffixChildren.find(e=>!e._isText),this._hasTextSuffix=!!this._suffixChildren.find(e=>e._isText)}_initializePrefixAndSuffix(){this._checkPrefixAndSuffixTypes(),sr(this._prefixChildren.changes,this._suffixChildren.changes).subscribe(()=>{this._checkPrefixAndSuffixTypes(),this._changeDetectorRef.markForCheck()})}_initializeSubscript(){this._hintChildren.changes.subscribe(()=>{this._processHints(),this._changeDetectorRef.markForCheck()}),this._errorChildren.changes.subscribe(()=>{this._syncDescribedByIds(),this._changeDetectorRef.markForCheck()}),this._validateHints(),this._syncDescribedByIds()}_assertFormFieldControl(){this._control}_updateFocusState(){let e=this._unwrapMaybeSignal(this._control.focused);e&&!this._isFocused?(this._isFocused=!0,this._lineRipple?.activate()):!e&&(this._isFocused||this._isFocused===null)&&(this._isFocused=!1,this._lineRipple?.deactivate()),this._elementRef.nativeElement.classList.toggle("mat-focused",e),this._textField?.nativeElement.classList.toggle("mdc-text-field--focused",e)}_syncOutlineLabelOffset(){Kp({earlyRead:()=>{if(this._appearanceSignal()!=="outline")return this._outlineLabelOffsetResizeObserver?.disconnect(),null;if(globalThis.ResizeObserver){this._outlineLabelOffsetResizeObserver||=new globalThis.ResizeObserver(()=>{this._writeOutlinedLabelStyles(this._getOutlinedLabelOffset())});for(let e of this._prefixSuffixContainers())this._outlineLabelOffsetResizeObserver.observe(e,{box:"border-box"})}return this._getOutlinedLabelOffset()},write:e=>this._writeOutlinedLabelStyles(e())})}_shouldAlwaysFloat(){return this.floatLabel==="always"}_hasOutline(){return this.appearance==="outline"}_forceDisplayInfixLabel(){return!this._platform.isBrowser&&this._prefixChildren.length&&!this._shouldLabelFloat()}_hasFloatingLabel=Je(()=>!!this._labelChild());_shouldLabelFloat(){return this._hasFloatingLabel()?this._shouldAlwaysFloat()||this._unwrapMaybeSignal(this._control.shouldLabelFloat):!1}_shouldForward(e){let i=this._control?.ngField||this._control?.ngControl;if(!i)return!1;if(Ta(i)){let r=i();return e==="valid"?r.valid():e==="dirty"?r.dirty():e==="touched"?r.touched():e==="pending"?r.pending():e==="untouched"?!r.touched():e==="pristine"?!r.dirty():e==="invalid"?!r.valid():!1}else{let r=i;return e==="valid"?r.valid:e==="dirty"?r.dirty:e==="touched"?r.touched:e==="pending"?r.pending:e==="untouched"?r.untouched:e==="pristine"?r.pristine:e==="invalid"?r.invalid:!1}}_getSubscriptMessageType(){return this._errorChildren&&this._errorChildren.length>0&&this._unwrapMaybeSignal(this._control.errorState)?"error":"hint"}_handleLabelResized(){this._refreshOutlineNotchWidth()}_refreshOutlineNotchWidth(){!this._hasOutline()||!this._floatingLabel||!this._shouldLabelFloat()?this._notchedOutline?._setNotchWidth(0):this._notchedOutline?._setNotchWidth(this._floatingLabel.getWidth())}_processHints(){this._validateHints(),this._syncDescribedByIds()}_validateHints(){this._hintChildren}_syncDescribedByIds(){if(this._control){let e=[];if(this._control.userAriaDescribedBy&&typeof this._control.userAriaDescribedBy=="string"&&e.push(...this._control.userAriaDescribedBy.split(" ")),this._getSubscriptMessageType()==="hint"){let o=this._hintChildren?this._hintChildren.find(s=>s.align==="start"):null,a=this._hintChildren?this._hintChildren.find(s=>s.align==="end"):null;o?e.push(o.id):this._hintLabel&&e.push(this._hintLabelId),a&&e.push(a.id)}else this._errorChildren&&e.push(...this._errorChildren.map(o=>o.id));let i=this._control.describedByIds,r;if(i){let o=this._describedByIds||e;r=e.concat(i.filter(a=>a&&!o.includes(a)))}else r=e;this._control.setDescribedByIds(r),this._describedByIds=e}}_getOutlinedLabelOffset(){if(!this._hasOutline()||!this._floatingLabel)return null;if(!this._iconPrefixContainer&&!this._textPrefixContainer)return["",null];if(!this._isAttachedToDom())return null;let e=this._iconPrefixContainer?.nativeElement,i=this._textPrefixContainer?.nativeElement,r=this._iconSuffixContainer?.nativeElement,o=this._textSuffixContainer?.nativeElement,a=e?.getBoundingClientRect().width??0,s=i?.getBoundingClientRect().width??0,c=r?.getBoundingClientRect().width??0,l=o?.getBoundingClientRect().width??0,d=this._currentDirection==="rtl"?"-1":"1",u=`${a+s}px`,p=`calc(${d} * (${u} + var(--mat-mdc-form-field-label-offset-x, 0px)))`,h=`var(--mat-mdc-form-field-label-transform, ${mR} translateX(${p}))`,y=a+s+c+l;return[h,y]}_writeOutlinedLabelStyles(e){if(e!==null){let[i,r]=e;this._floatingLabel&&(this._floatingLabel.element.style.transform=i),r!==null&&this._notchedOutline?._setMaxWidth(r)}}_isAttachedToDom(){let e=this._elementRef.nativeElement;if(e.getRootNode){let i=e.getRootNode();return i&&i!==e}return document.documentElement.contains(e)}static \u0275fac=function(i){return new(i||t)};static \u0275cmp=(function(){let e=["iconPrefixContainer"],i=["textPrefixContainer"],r=["iconSuffixContainer"],o=["textSuffixContainer"],a=["textField"],s=["*",[["mat-label"]],[["","matPrefix",""],["","matIconPrefix",""]],[["","matTextPrefix",""]],[["","matTextSuffix",""]],[["","matSuffix",""],["","matIconSuffix",""]],[["mat-error"],["","matError",""]],[["mat-hint",3,"align","end"]],[["mat-hint","align","end"]]],c=["*","mat-label","[matPrefix], [matIconPrefix]","[matTextPrefix]","[matTextSuffix]","[matSuffix], [matIconSuffix]","mat-error, [matError]","mat-hint:not([align='end'])","mat-hint[align='end']"];function l(S,W){S&1&&Ke(0,"span",21)}function d(S,W){if(S&1&&(w(0,"label",20),re(1,1),le(2,l,1,0,"span",21),C()),S&2){let v=Me(2);Ye("floating",v._shouldLabelFloat())("monitorResize",v._hasOutline())("id",v._labelId),we("for",v._control.disableAutomaticLabeling?null:v._control.id),A(2),de(!v.hideRequiredMarker&&v._unwrapMaybeSignal(v._control.required)?2:-1)}}function u(S,W){if(S&1&&le(0,d,3,5,"label",20),S&2){let v=Me();de(v._hasFloatingLabel()?0:-1)}}function f(S,W){S&1&&Ke(0,"div",7)}function p(S,W){}function h(S,W){if(S&1&&ti(0,p,0,0,"ng-template",13),S&2){Me(2);let v=Zc(1);Ye("ngTemplateOutlet",v)}}function y(S,W){if(S&1&&(w(0,"div",9),le(1,h,1,1,null,13),C()),S&2){let v=Me();Ye("matFormFieldNotchedOutlineOpen",v._shouldLabelFloat()),A(),de(v._forceDisplayInfixLabel()?-1:1)}}function b(S,W){S&1&&(w(0,"div",10,2),re(2,2),C())}function N(S,W){S&1&&(w(0,"div",11,3),re(2,3),C())}function T(S,W){}function Le(S,W){if(S&1&&ti(0,T,0,0,"ng-template",13),S&2){Me();let v=Zc(1);Ye("ngTemplateOutlet",v)}}function pt(S,W){S&1&&(w(0,"div",14,4),re(2,4),C())}function ft(S,W){S&1&&(w(0,"div",15,5),re(2,5),C())}function Ve(S,W){S&1&&Ke(0,"div",16)}function At(S,W){S&1&&(w(0,"div",18),re(1,6),C())}function Ct(S,W){if(S&1&&(w(0,"mat-hint",22),z(1),C()),S&2){let v=Me(2);Ye("id",v._hintLabelId),A(),ut(v.hintLabel)}}function at(S,W){if(S&1&&(w(0,"div",19),le(1,Ct,2,2,"mat-hint",22),re(2,7),Ke(3,"div",23),re(4,8),C()),S&2){let v=Me();A(),de(v.hintLabel?1:-1)}}return Q({type:t,selectors:[["mat-form-field"]],contentQueries:function(W,v,Y){if(W&1&&(qc(Y,v._labelChild,Aa,5),ni(Y,qf,5)(Y,wx,5)(Y,Cx,5)(Y,cR,5)(Y,$f,5)),W&2){Kc();let je;J(je=ee())&&(v._formFieldControl=je.first),J(je=ee())&&(v._prefixChildren=je),J(je=ee())&&(v._suffixChildren=je),J(je=ee())&&(v._errorChildren=je),J(je=ee())&&(v._hintChildren=je)}},viewQuery:function(W,v){if(W&1&&(Yc(v._iconPrefixContainerSignal,e,5)(v._textPrefixContainerSignal,i,5)(v._iconSuffixContainerSignal,r,5)(v._textSuffixContainerSignal,o,5),Ut(a,5)(e,5)(i,5)(r,5)(o,5)(hx,5)(yx,5)(vx,5)),W&2){Kc(4);let Y;J(Y=ee())&&(v._textField=Y.first),J(Y=ee())&&(v._iconPrefixContainer=Y.first),J(Y=ee())&&(v._textPrefixContainer=Y.first),J(Y=ee())&&(v._iconSuffixContainer=Y.first),J(Y=ee())&&(v._textSuffixContainer=Y.first),J(Y=ee())&&(v._floatingLabel=Y.first),J(Y=ee())&&(v._notchedOutline=Y.first),J(Y=ee())&&(v._lineRipple=Y.first)}},hostAttrs:[1,"mat-mdc-form-field"],hostVars:38,hostBindings:function(W,v){W&2&&ae("mat-mdc-form-field-label-always-float",v._shouldAlwaysFloat())("mat-mdc-form-field-has-icon-prefix",v._hasIconPrefix)("mat-mdc-form-field-has-icon-suffix",v._hasIconSuffix)("mat-form-field-invalid",v._unwrapMaybeSignal(v._control.errorState))("mat-form-field-disabled",v._unwrapMaybeSignal(v._control.disabled))("mat-form-field-autofilled",v._unwrapMaybeSignal(v._control.autofilled))("mat-form-field-appearance-fill",v.appearance=="fill")("mat-form-field-appearance-outline",v.appearance=="outline")("mat-form-field-hide-placeholder",v._hasFloatingLabel()&&!v._shouldLabelFloat())("mat-primary",v.color!=="accent"&&v.color!=="warn")("mat-accent",v.color==="accent")("mat-warn",v.color==="warn")("ng-untouched",v._shouldForward("untouched"))("ng-touched",v._shouldForward("touched"))("ng-pristine",v._shouldForward("pristine"))("ng-dirty",v._shouldForward("dirty"))("ng-valid",v._shouldForward("valid"))("ng-invalid",v._shouldForward("invalid"))("ng-pending",v._shouldForward("pending"))},inputs:{hideRequiredMarker:"hideRequiredMarker",color:"color",floatLabel:"floatLabel",appearance:"appearance",subscriptSizing:"subscriptSizing",hintLabel:"hintLabel"},exportAs:["matFormField"],features:[Qe([{provide:Yf,useExisting:t},{provide:xx,useExisting:t}])],ngContentSelectors:c,decls:18,vars:21,consts:[["labelTemplate",""],["textField",""],["iconPrefixContainer",""],["textPrefixContainer",""],["textSuffixContainer",""],["iconSuffixContainer",""],[1,"mat-mdc-text-field-wrapper","mdc-text-field",3,"click"],[1,"mat-mdc-form-field-focus-overlay"],[1,"mat-mdc-form-field-flex"],["matFormFieldNotchedOutline","",3,"matFormFieldNotchedOutlineOpen"],[1,"mat-mdc-form-field-icon-prefix"],[1,"mat-mdc-form-field-text-prefix"],[1,"mat-mdc-form-field-infix"],[3,"ngTemplateOutlet"],[1,"mat-mdc-form-field-text-suffix"],[1,"mat-mdc-form-field-icon-suffix"],["matFormFieldLineRipple",""],["aria-atomic","true","aria-live","polite",1,"mat-mdc-form-field-subscript-wrapper","mat-mdc-form-field-bottom-align"],[1,"mat-mdc-form-field-error-wrapper"],[1,"mat-mdc-form-field-hint-wrapper"],["matFormFieldFloatingLabel","",3,"floating","monitorResize","id"],["aria-hidden","true",1,"mat-mdc-form-field-required-marker","mdc-floating-label--required"],[3,"id"],[1,"mat-mdc-form-field-hint-spacer"]],template:function(W,v){if(W&1&&(Xe(s),ti(0,u,1,1,"ng-template",null,0,Pp),w(2,"div",6,1),me("click",function(je){return v._control.onContainerClick(je)}),le(4,f,1,0,"div",7),w(5,"div",8),le(6,y,2,2,"div",9),le(7,b,3,0,"div",10),le(8,N,3,0,"div",11),w(9,"div",12),le(10,Le,1,1,null,13),re(11),C(),le(12,pt,3,0,"div",14),le(13,ft,3,0,"div",15),C(),le(14,Ve,1,0,"div",16),C(),w(15,"div",17),le(16,At,2,0,"div",18)(17,at,5,1,"div",19),C()),W&2){let Y,je=v._unwrapMaybeSignal(v._control.disabled);A(2),ae("mdc-text-field--filled",!v._hasOutline())("mdc-text-field--outlined",v._hasOutline())("mdc-text-field--no-label",!v._hasFloatingLabel())("mdc-text-field--disabled",je)("mdc-text-field--invalid",v._unwrapMaybeSignal(v._control.errorState)),A(2),de(!v._hasOutline()&&!je?4:-1),A(2),de(v._hasOutline()?6:-1),A(),de(v._hasIconPrefix?7:-1),A(),de(v._hasTextPrefix?8:-1),A(2),de(!v._hasOutline()||v._forceDisplayInfixLabel()?10:-1),A(2),de(v._hasTextSuffix?12:-1),A(),de(v._hasIconSuffix?13:-1),A(),de(v._hasOutline()?-1:14),A(),ae("mat-mdc-form-field-subscript-dynamic-size",v.subscriptSizing==="dynamic");let vd=v._getSubscriptMessageType();A(),de((Y=vd)==="error"?16:Y==="hint"?17:-1)}},dependencies:[hx,yx,Xp,vx,$f],styles:[`.mdc-text-field {
  display: inline-flex;
  align-items: baseline;
  padding: 0 16px;
  position: relative;
  box-sizing: border-box;
  overflow: hidden;
  will-change: opacity, transform, color;
  border-top-left-radius: 4px;
  border-top-right-radius: 4px;
  border-bottom-right-radius: 0;
  border-bottom-left-radius: 0;
}

.mdc-text-field__input {
  width: 100%;
  min-width: 0;
  border: none;
  border-radius: 0;
  background: none;
  padding: 0;
  -moz-appearance: none;
  -webkit-appearance: none;
  height: 28px;
}
.mdc-text-field__input::-webkit-calendar-picker-indicator, .mdc-text-field__input::-webkit-search-cancel-button {
  display: none;
}
.mdc-text-field__input::-ms-clear {
  display: none;
}
.mdc-text-field__input:focus {
  outline: none;
}
.mdc-text-field__input:invalid {
  box-shadow: none;
}
.mdc-text-field__input::placeholder {
  opacity: 0;
}
.mdc-text-field__input::-moz-placeholder {
  opacity: 0;
}
.mdc-text-field__input::-webkit-input-placeholder {
  opacity: 0;
}
.mdc-text-field__input:-ms-input-placeholder {
  opacity: 0;
}
.mdc-text-field--no-label .mdc-text-field__input::placeholder, .mdc-text-field--focused .mdc-text-field__input::placeholder {
  opacity: 1;
}
.mdc-text-field--no-label .mdc-text-field__input::-moz-placeholder, .mdc-text-field--focused .mdc-text-field__input::-moz-placeholder {
  opacity: 1;
}
.mdc-text-field--no-label .mdc-text-field__input::-webkit-input-placeholder, .mdc-text-field--focused .mdc-text-field__input::-webkit-input-placeholder {
  opacity: 1;
}
.mdc-text-field--no-label .mdc-text-field__input:-ms-input-placeholder, .mdc-text-field--focused .mdc-text-field__input:-ms-input-placeholder {
  opacity: 1;
}
.mdc-text-field--%NS%disabled:not(.mdc-text-field--no-label) .mdc-text-field__input.mat-mdc-input-disabled-interactive::placeholder {
  opacity: 0;
}
.mdc-text-field--%NS%disabled:not(.mdc-text-field--no-label) .mdc-text-field__input.mat-mdc-input-disabled-interactive::-moz-placeholder {
  opacity: 0;
}
.mdc-text-field--%NS%disabled:not(.mdc-text-field--no-label) .mdc-text-field__input.mat-mdc-input-disabled-interactive::-webkit-input-placeholder {
  opacity: 0;
}
.mdc-text-field--%NS%disabled:not(.mdc-text-field--no-label) .mdc-text-field__input.mat-mdc-input-disabled-interactive:-ms-input-placeholder {
  opacity: 0;
}
.mdc-text-field--outlined .mdc-text-field__input, .mdc-text-field--filled.mdc-text-field--no-label .mdc-text-field__input {
  height: 100%;
}
.mdc-text-field--outlined .mdc-text-field__input {
  display: flex;
  border: none !important;
  background-color: transparent;
}
.mdc-text-field--disabled .mdc-text-field__input {
  pointer-events: auto;
}
.mdc-text-field--%NS%filled:not(.mdc-text-field--disabled) .mdc-text-field__input {
  color: var(--%NS%mat-form-field-filled-input-text-color, var(--%NS%mat-sys-on-surface));
  caret-color: var(--%NS%mat-form-field-filled-caret-color, var(--%NS%mat-sys-primary));
}
.mdc-text-field--%NS%filled:not(.mdc-text-field--disabled) .mdc-text-field__input::placeholder {
  color: var(--%NS%mat-form-field-filled-input-text-placeholder-color, var(--%NS%mat-sys-on-surface-variant));
}
.mdc-text-field--%NS%filled:not(.mdc-text-field--disabled) .mdc-text-field__input::-moz-placeholder {
  color: var(--%NS%mat-form-field-filled-input-text-placeholder-color, var(--%NS%mat-sys-on-surface-variant));
}
.mdc-text-field--%NS%filled:not(.mdc-text-field--disabled) .mdc-text-field__input::-webkit-input-placeholder {
  color: var(--%NS%mat-form-field-filled-input-text-placeholder-color, var(--%NS%mat-sys-on-surface-variant));
}
.mdc-text-field--%NS%filled:not(.mdc-text-field--disabled) .mdc-text-field__input:-ms-input-placeholder {
  color: var(--%NS%mat-form-field-filled-input-text-placeholder-color, var(--%NS%mat-sys-on-surface-variant));
}
.mdc-text-field--%NS%outlined:not(.mdc-text-field--disabled) .mdc-text-field__input {
  color: var(--%NS%mat-form-field-outlined-input-text-color, var(--%NS%mat-sys-on-surface));
  caret-color: var(--%NS%mat-form-field-outlined-caret-color, var(--%NS%mat-sys-primary));
}
.mdc-text-field--%NS%outlined:not(.mdc-text-field--disabled) .mdc-text-field__input::placeholder {
  color: var(--%NS%mat-form-field-outlined-input-text-placeholder-color, var(--%NS%mat-sys-on-surface-variant));
}
.mdc-text-field--%NS%outlined:not(.mdc-text-field--disabled) .mdc-text-field__input::-moz-placeholder {
  color: var(--%NS%mat-form-field-outlined-input-text-placeholder-color, var(--%NS%mat-sys-on-surface-variant));
}
.mdc-text-field--%NS%outlined:not(.mdc-text-field--disabled) .mdc-text-field__input::-webkit-input-placeholder {
  color: var(--%NS%mat-form-field-outlined-input-text-placeholder-color, var(--%NS%mat-sys-on-surface-variant));
}
.mdc-text-field--%NS%outlined:not(.mdc-text-field--disabled) .mdc-text-field__input:-ms-input-placeholder {
  color: var(--%NS%mat-form-field-outlined-input-text-placeholder-color, var(--%NS%mat-sys-on-surface-variant));
}
.mdc-text-field--filled.mdc-text-field--%NS%invalid:not(.mdc-text-field--disabled) .mdc-text-field__input {
  caret-color: var(--%NS%mat-form-field-filled-error-caret-color, var(--%NS%mat-sys-error));
}
.mdc-text-field--outlined.mdc-text-field--%NS%invalid:not(.mdc-text-field--disabled) .mdc-text-field__input {
  caret-color: var(--%NS%mat-form-field-outlined-error-caret-color, var(--%NS%mat-sys-error));
}
.mdc-text-field--filled.mdc-text-field--disabled .mdc-text-field__input {
  color: var(--%NS%mat-form-field-filled-disabled-input-text-color, color-mix(in srgb, var(--%NS%mat-sys-on-surface) 38%, transparent));
}
.mdc-text-field--outlined.mdc-text-field--disabled .mdc-text-field__input {
  color: var(--%NS%mat-form-field-outlined-disabled-input-text-color, color-mix(in srgb, var(--%NS%mat-sys-on-surface) 38%, transparent));
}
@media (forced-colors: active) {
  .mdc-text-field--disabled .mdc-text-field__input {
    background-color: Window;
  }
}

.mdc-text-field--filled {
  height: 56px;
  border-bottom-right-radius: 0;
  border-bottom-left-radius: 0;
  border-top-left-radius: var(--%NS%mat-form-field-filled-container-shape, var(--%NS%mat-sys-corner-extra-small));
  border-top-right-radius: var(--%NS%mat-form-field-filled-container-shape, var(--%NS%mat-sys-corner-extra-small));
}
.mdc-text-field--%NS%filled:not(.mdc-text-field--disabled) {
  background-color: var(--%NS%mat-form-field-filled-container-color, var(--%NS%mat-sys-surface-variant));
}
.mdc-text-field--filled.mdc-text-field--disabled {
  background-color: var(--%NS%mat-form-field-filled-disabled-container-color, color-mix(in srgb, var(--%NS%mat-sys-on-surface) 4%, transparent));
}

.mdc-text-field--outlined {
  height: 56px;
  overflow: visible;
  padding-right: max(16px, var(--%NS%mat-form-field-outlined-container-shape, var(--%NS%mat-sys-corner-extra-small)));
  padding-left: max(16px, var(--%NS%mat-form-field-outlined-container-shape, var(--%NS%mat-sys-corner-extra-small)) + 4px);
}
[dir=rtl] .mdc-text-field--outlined {
  padding-right: max(16px, var(--%NS%mat-form-field-outlined-container-shape, var(--%NS%mat-sys-corner-extra-small)) + 4px);
  padding-left: max(16px, var(--%NS%mat-form-field-outlined-container-shape, var(--%NS%mat-sys-corner-extra-small)));
}

.mdc-floating-label {
  position: absolute;
  left: 0;
  transform-origin: left top;
  line-height: 1.15rem;
  text-align: left;
  text-overflow: ellipsis;
  white-space: nowrap;
  cursor: text;
  overflow: hidden;
  will-change: transform;
}
[dir=rtl] .mdc-floating-label {
  right: 0;
  left: auto;
  transform-origin: right top;
  text-align: right;
}
.mdc-text-field .mdc-floating-label {
  top: 50%;
  transform: translateY(-50%);
  pointer-events: none;
}
.mdc-notched-outline .mdc-floating-label {
  display: inline-block;
  position: relative;
  max-width: 100%;
}
.mdc-text-field--outlined .mdc-floating-label {
  left: 4px;
  right: auto;
}
[dir=rtl] .mdc-text-field--outlined .mdc-floating-label {
  left: auto;
  right: 4px;
}
.mdc-text-field--filled .mdc-floating-label {
  left: 16px;
  right: auto;
}
[dir=rtl] .mdc-text-field--filled .mdc-floating-label {
  left: auto;
  right: 16px;
}
.mdc-text-field--disabled .mdc-floating-label {
  cursor: default;
}
@media (forced-colors: active) {
  .mdc-text-field--disabled .mdc-floating-label {
    z-index: 1;
  }
}
.mdc-text-field--filled.mdc-text-field--no-label .mdc-floating-label {
  display: none;
}
.mdc-text-field--%NS%filled:not(.mdc-text-field--disabled) .mdc-floating-label {
  color: var(--%NS%mat-form-field-filled-label-text-color, var(--%NS%mat-sys-on-surface-variant));
}
.mdc-text-field--%NS%filled:not(.mdc-text-field--disabled).mdc-text-field--focused .mdc-floating-label {
  color: var(--%NS%mat-form-field-filled-focus-label-text-color, var(--%NS%mat-sys-primary));
}
.mdc-text-field--%NS%filled:not(.mdc-text-field--disabled):not(.mdc-text-field--focused):hover .mdc-floating-label {
  color: var(--%NS%mat-form-field-filled-hover-label-text-color, var(--%NS%mat-sys-on-surface-variant));
}
.mdc-text-field--filled.mdc-text-field--disabled .mdc-floating-label {
  color: var(--%NS%mat-form-field-filled-disabled-label-text-color, color-mix(in srgb, var(--%NS%mat-sys-on-surface) 38%, transparent));
}
.mdc-text-field--%NS%filled:not(.mdc-text-field--disabled).mdc-text-field--invalid .mdc-floating-label {
  color: var(--%NS%mat-form-field-filled-error-label-text-color, var(--%NS%mat-sys-error));
}
.mdc-text-field--%NS%filled:not(.mdc-text-field--disabled).mdc-text-field--invalid.mdc-text-field--focused .mdc-floating-label {
  color: var(--%NS%mat-form-field-filled-error-focus-label-text-color, var(--%NS%mat-sys-error));
}
.mdc-text-field--%NS%filled:not(.mdc-text-field--disabled).mdc-text-field--%NS%invalid:not(.mdc-text-field--disabled):hover .mdc-floating-label {
  color: var(--%NS%mat-form-field-filled-error-hover-label-text-color, var(--%NS%mat-sys-on-error-container));
}
.mdc-text-field--filled .mdc-floating-label {
  font-family: var(--%NS%mat-form-field-filled-label-text-font, var(--%NS%mat-sys-body-large-font));
  font-size: var(--%NS%mat-form-field-filled-label-text-size, var(--%NS%mat-sys-body-large-size));
  font-weight: var(--%NS%mat-form-field-filled-label-text-weight, var(--%NS%mat-sys-body-large-weight));
  letter-spacing: var(--%NS%mat-form-field-filled-label-text-tracking, var(--%NS%mat-sys-body-large-tracking));
}
.mdc-text-field--%NS%outlined:not(.mdc-text-field--disabled) .mdc-floating-label {
  color: var(--%NS%mat-form-field-outlined-label-text-color, var(--%NS%mat-sys-on-surface-variant));
}
.mdc-text-field--%NS%outlined:not(.mdc-text-field--disabled).mdc-text-field--focused .mdc-floating-label {
  color: var(--%NS%mat-form-field-outlined-focus-label-text-color, var(--%NS%mat-sys-primary));
}
.mdc-text-field--%NS%outlined:not(.mdc-text-field--disabled):not(.mdc-text-field--focused):hover .mdc-floating-label {
  color: var(--%NS%mat-form-field-outlined-hover-label-text-color, var(--%NS%mat-sys-on-surface));
}
.mdc-text-field--outlined.mdc-text-field--disabled .mdc-floating-label {
  color: var(--%NS%mat-form-field-outlined-disabled-label-text-color, color-mix(in srgb, var(--%NS%mat-sys-on-surface) 38%, transparent));
}
.mdc-text-field--%NS%outlined:not(.mdc-text-field--disabled).mdc-text-field--invalid .mdc-floating-label {
  color: var(--%NS%mat-form-field-outlined-error-label-text-color, var(--%NS%mat-sys-error));
}
.mdc-text-field--%NS%outlined:not(.mdc-text-field--disabled).mdc-text-field--invalid.mdc-text-field--focused .mdc-floating-label {
  color: var(--%NS%mat-form-field-outlined-error-focus-label-text-color, var(--%NS%mat-sys-error));
}
.mdc-text-field--%NS%outlined:not(.mdc-text-field--disabled).mdc-text-field--%NS%invalid:not(.mdc-text-field--disabled):hover .mdc-floating-label {
  color: var(--%NS%mat-form-field-outlined-error-hover-label-text-color, var(--%NS%mat-sys-on-error-container));
}
.mdc-text-field--outlined .mdc-floating-label {
  font-family: var(--%NS%mat-form-field-outlined-label-text-font, var(--%NS%mat-sys-body-large-font));
  font-size: var(--%NS%mat-form-field-outlined-label-text-size, var(--%NS%mat-sys-body-large-size));
  font-weight: var(--%NS%mat-form-field-outlined-label-text-weight, var(--%NS%mat-sys-body-large-weight));
  letter-spacing: var(--%NS%mat-form-field-outlined-label-text-tracking, var(--%NS%mat-sys-body-large-tracking));
}

.mdc-floating-label--float-above {
  cursor: auto;
  transform: translateY(-106%) scale(0.75);
}
.mdc-text-field--filled .mdc-floating-label--float-above {
  transform: translateY(-106%) scale(0.75);
}
.mdc-text-field--outlined .mdc-floating-label--float-above {
  transform: translateY(-37.25px) scale(1);
  font-size: 0.75rem;
}
.mdc-notched-outline .mdc-floating-label--float-above {
  text-overflow: clip;
}
.mdc-notched-outline--upgraded .mdc-floating-label--float-above {
  max-width: 133.3333333333%;
}
.mdc-text-field--outlined.mdc-notched-outline--upgraded .mdc-floating-label--float-above, .mdc-text-field--outlined .mdc-notched-outline--upgraded .mdc-floating-label--float-above {
  transform: translateY(-34.75px) scale(0.75);
}
.mdc-text-field--outlined.mdc-notched-outline--upgraded .mdc-floating-label--float-above, .mdc-text-field--outlined .mdc-notched-outline--upgraded .mdc-floating-label--float-above {
  font-size: 1rem;
}

.mdc-floating-label--%NS%required:not(.mdc-floating-label--hide-required-marker)::after {
  margin-left: 1px;
  margin-right: 0;
  content: "*";
}
[dir=rtl] .mdc-floating-label--%NS%required:not(.mdc-floating-label--hide-required-marker)::after {
  margin-left: 0;
  margin-right: 1px;
}

.mdc-notched-outline {
  display: flex;
  position: absolute;
  top: 0;
  right: 0;
  left: 0;
  box-sizing: border-box;
  width: 100%;
  max-width: 100%;
  height: 100%;
  text-align: left;
  pointer-events: none;
}
[dir=rtl] .mdc-notched-outline {
  text-align: right;
}
.mdc-text-field--outlined .mdc-notched-outline {
  z-index: 1;
}

.mat-mdc-notch-piece {
  box-sizing: border-box;
  height: 100%;
  pointer-events: none;
  border: none;
  border-top: 1px solid;
  border-bottom: 1px solid;
}
.mdc-text-field--focused .mat-mdc-notch-piece {
  border-width: 2px;
}
.mdc-text-field--%NS%outlined:not(.mdc-text-field--disabled) .mat-mdc-notch-piece {
  border-color: var(--%NS%mat-form-field-outlined-outline-color, var(--%NS%mat-sys-outline));
  border-width: var(--%NS%mat-form-field-outlined-outline-width, 1px);
}
.mdc-text-field--%NS%outlined:not(.mdc-text-field--disabled):not(.mdc-text-field--focused):hover .mat-mdc-notch-piece {
  border-color: var(--%NS%mat-form-field-outlined-hover-outline-color, var(--%NS%mat-sys-on-surface));
}
.mdc-text-field--%NS%outlined:not(.mdc-text-field--disabled).mdc-text-field--focused .mat-mdc-notch-piece {
  border-color: var(--%NS%mat-form-field-outlined-focus-outline-color, var(--%NS%mat-sys-primary));
}
.mdc-text-field--outlined.mdc-text-field--disabled .mat-mdc-notch-piece {
  border-color: var(--%NS%mat-form-field-outlined-disabled-outline-color, color-mix(in srgb, var(--%NS%mat-sys-on-surface) 12%, transparent));
}
.mdc-text-field--%NS%outlined:not(.mdc-text-field--disabled).mdc-text-field--invalid .mat-mdc-notch-piece {
  border-color: var(--%NS%mat-form-field-outlined-error-outline-color, var(--%NS%mat-sys-error));
}
.mdc-text-field--%NS%outlined:not(.mdc-text-field--disabled).mdc-text-field--%NS%invalid:not(.mdc-text-field--focused):hover .mdc-notched-outline .mat-mdc-notch-piece {
  border-color: var(--%NS%mat-form-field-outlined-error-hover-outline-color, var(--%NS%mat-sys-on-error-container));
}
.mdc-text-field--%NS%outlined:not(.mdc-text-field--disabled).mdc-text-field--invalid.mdc-text-field--focused .mat-mdc-notch-piece {
  border-color: var(--%NS%mat-form-field-outlined-error-focus-outline-color, var(--%NS%mat-sys-error));
}
.mdc-text-field--%NS%outlined:not(.mdc-text-field--disabled).mdc-text-field--focused .mdc-notched-outline .mat-mdc-notch-piece {
  border-width: var(--%NS%mat-form-field-outlined-focus-outline-width, 2px);
}

.mdc-notched-outline__leading {
  border-left: 1px solid;
  border-right: none;
  border-top-right-radius: 0;
  border-bottom-right-radius: 0;
  border-top-left-radius: var(--%NS%mat-form-field-outlined-container-shape, var(--%NS%mat-sys-corner-extra-small));
  border-bottom-left-radius: var(--%NS%mat-form-field-outlined-container-shape, var(--%NS%mat-sys-corner-extra-small));
}
.mdc-text-field--outlined .mdc-notched-outline .mdc-notched-outline__leading {
  width: max(12px, var(--%NS%mat-form-field-outlined-container-shape, var(--%NS%mat-sys-corner-extra-small)));
}
[dir=rtl] .mdc-notched-outline__leading {
  border-left: none;
  border-right: 1px solid;
  border-bottom-left-radius: 0;
  border-top-left-radius: 0;
  border-top-right-radius: var(--%NS%mat-form-field-outlined-container-shape, var(--%NS%mat-sys-corner-extra-small));
  border-bottom-right-radius: var(--%NS%mat-form-field-outlined-container-shape, var(--%NS%mat-sys-corner-extra-small));
}

.mdc-notched-outline__trailing {
  flex-grow: 1;
  border-left: none;
  border-right: 1px solid;
  border-top-left-radius: 0;
  border-bottom-left-radius: 0;
  border-top-right-radius: var(--%NS%mat-form-field-outlined-container-shape, var(--%NS%mat-sys-corner-extra-small));
  border-bottom-right-radius: var(--%NS%mat-form-field-outlined-container-shape, var(--%NS%mat-sys-corner-extra-small));
}
[dir=rtl] .mdc-notched-outline__trailing {
  border-left: 1px solid;
  border-right: none;
  border-top-right-radius: 0;
  border-bottom-right-radius: 0;
  border-top-left-radius: var(--%NS%mat-form-field-outlined-container-shape, var(--%NS%mat-sys-corner-extra-small));
  border-bottom-left-radius: var(--%NS%mat-form-field-outlined-container-shape, var(--%NS%mat-sys-corner-extra-small));
}

.mdc-notched-outline__notch {
  flex: 0 0 auto;
  width: auto;
}
.mdc-text-field--outlined .mdc-notched-outline .mdc-notched-outline__notch {
  max-width: min(var(--%NS%mat-form-field-notch-max-width, 100%), calc(100% - max(12px, var(--%NS%mat-form-field-outlined-container-shape, var(--%NS%mat-sys-corner-extra-small))) * 2));
}
.mdc-text-field--outlined .mdc-notched-outline--notched .mdc-notched-outline__notch {
  max-width: min(100%, calc(100% - max(12px, var(--%NS%mat-form-field-outlined-container-shape, var(--%NS%mat-sys-corner-extra-small))) * 2));
}
.mdc-text-field--outlined .mdc-notched-outline--notched .mdc-notched-outline__notch {
  padding-top: 1px;
}
.mdc-text-field--focused.mdc-text-field--outlined .mdc-notched-outline--notched .mdc-notched-outline__notch {
  padding-top: 2px;
}
.mdc-notched-outline--notched .mdc-notched-outline__notch {
  padding-left: 0;
  padding-right: 8px;
  border-top: none;
}
[dir=rtl] .mdc-notched-outline--notched .mdc-notched-outline__notch {
  padding-left: 8px;
  padding-right: 0;
}
.mdc-notched-outline--no-label .mdc-notched-outline__notch {
  display: none;
}

.mdc-line-ripple::before, .mdc-line-ripple::after {
  position: absolute;
  bottom: 0;
  left: 0;
  width: 100%;
  border-bottom-style: solid;
  content: "";
}
.mdc-line-ripple::before {
  z-index: 1;
  border-bottom-width: var(--%NS%mat-form-field-filled-active-indicator-height, 1px);
}
.mdc-text-field--%NS%filled:not(.mdc-text-field--disabled) .mdc-line-ripple::before {
  border-bottom-color: var(--%NS%mat-form-field-filled-active-indicator-color, var(--%NS%mat-sys-on-surface-variant));
}
.mdc-text-field--%NS%filled:not(.mdc-text-field--disabled):not(.mdc-text-field--focused):hover .mdc-line-ripple::before {
  border-bottom-color: var(--%NS%mat-form-field-filled-hover-active-indicator-color, var(--%NS%mat-sys-on-surface));
}
.mdc-text-field--filled.mdc-text-field--disabled .mdc-line-ripple::before {
  border-bottom-color: var(--%NS%mat-form-field-filled-disabled-active-indicator-color, color-mix(in srgb, var(--%NS%mat-sys-on-surface) 38%, transparent));
}
.mdc-text-field--%NS%filled:not(.mdc-text-field--disabled).mdc-text-field--invalid .mdc-line-ripple::before {
  border-bottom-color: var(--%NS%mat-form-field-filled-error-active-indicator-color, var(--%NS%mat-sys-error));
}
.mdc-text-field--%NS%filled:not(.mdc-text-field--disabled).mdc-text-field--%NS%invalid:not(.mdc-text-field--focused):hover .mdc-line-ripple::before {
  border-bottom-color: var(--%NS%mat-form-field-filled-error-hover-active-indicator-color, var(--%NS%mat-sys-on-error-container));
}
.mdc-line-ripple::after {
  transform: scaleX(0);
  opacity: 0;
  z-index: 2;
}
.mdc-text-field--filled .mdc-line-ripple::after {
  border-bottom-width: var(--%NS%mat-form-field-filled-focus-active-indicator-height, 2px);
}
.mdc-text-field--%NS%filled:not(.mdc-text-field--disabled) .mdc-line-ripple::after {
  border-bottom-color: var(--%NS%mat-form-field-filled-focus-active-indicator-color, var(--%NS%mat-sys-primary));
}
.mdc-text-field--filled.mdc-text-field--%NS%invalid:not(.mdc-text-field--disabled) .mdc-line-ripple::after {
  border-bottom-color: var(--%NS%mat-form-field-filled-error-focus-active-indicator-color, var(--%NS%mat-sys-error));
}

.mdc-line-ripple--%NS%active::after {
  transform: scaleX(1);
  opacity: 1;
}

.mdc-line-ripple--%NS%deactivating::after {
  opacity: 0;
}

.mdc-text-field--disabled {
  pointer-events: none;
}

.mat-mdc-form-field-textarea-control {
  vertical-align: middle;
  resize: vertical;
  box-sizing: border-box;
  height: auto;
  margin: 0;
  padding: 0;
  border: none;
  overflow: auto;
}

.mat-mdc-form-field-input-control.mat-mdc-form-field-input-control {
  -moz-osx-font-smoothing: grayscale;
  -webkit-font-smoothing: antialiased;
  font: inherit;
  letter-spacing: inherit;
  text-decoration: inherit;
  text-transform: inherit;
  border: none;
}

.mat-mdc-form-field .mat-mdc-floating-label.mdc-floating-label {
  -moz-osx-font-smoothing: grayscale;
  -webkit-font-smoothing: antialiased;
  line-height: normal;
  pointer-events: all;
  will-change: auto;
}

.mat-mdc-form-field:not(.mat-form-field-disabled) .mat-mdc-floating-label.mdc-floating-label {
  cursor: inherit;
}

.mdc-text-field--%NS%no-label:not(.mdc-text-field--textarea) .mat-mdc-form-field-input-control.mdc-text-field__input,
.mat-mdc-text-field-wrapper .mat-mdc-form-field-input-control {
  height: auto;
}

.mat-mdc-text-field-wrapper .mat-mdc-form-field-input-control.mdc-text-field__input[type=color] {
  height: 23px;
}

.mat-mdc-text-field-wrapper {
  height: auto;
  flex: auto;
  will-change: auto;
}

.mat-mdc-form-field-has-icon-prefix .mat-mdc-text-field-wrapper {
  padding-left: 0;
  --%NS%mat-mdc-form-field-label-offset-x: -16px;
}

.mat-mdc-form-field-has-icon-suffix .mat-mdc-text-field-wrapper {
  padding-right: 0;
}

[dir=rtl] .mat-mdc-text-field-wrapper {
  padding-left: 16px;
  padding-right: 16px;
}
[dir=rtl] .mat-mdc-form-field-has-icon-suffix .mat-mdc-text-field-wrapper {
  padding-left: 0;
}
[dir=rtl] .mat-mdc-form-field-has-icon-prefix .mat-mdc-text-field-wrapper {
  padding-right: 0;
}

.mat-form-field-disabled .mdc-text-field__input::placeholder {
  color: var(--%NS%mat-form-field-disabled-input-text-placeholder-color, color-mix(in srgb, var(--%NS%mat-sys-on-surface) 38%, transparent));
}
.mat-form-field-disabled .mdc-text-field__input::-moz-placeholder {
  color: var(--%NS%mat-form-field-disabled-input-text-placeholder-color, color-mix(in srgb, var(--%NS%mat-sys-on-surface) 38%, transparent));
}
.mat-form-field-disabled .mdc-text-field__input::-webkit-input-placeholder {
  color: var(--%NS%mat-form-field-disabled-input-text-placeholder-color, color-mix(in srgb, var(--%NS%mat-sys-on-surface) 38%, transparent));
}
.mat-form-field-disabled .mdc-text-field__input:-ms-input-placeholder {
  color: var(--%NS%mat-form-field-disabled-input-text-placeholder-color, color-mix(in srgb, var(--%NS%mat-sys-on-surface) 38%, transparent));
}

.mat-mdc-form-field-label-always-float .mdc-text-field__input::placeholder {
  transition-delay: 40ms;
  transition-duration: 110ms;
  opacity: 1;
}

.mat-mdc-text-field-wrapper .mat-mdc-form-field-infix .mat-mdc-floating-label {
  left: auto;
  right: auto;
}

.mat-mdc-text-field-wrapper.mdc-text-field--outlined .mdc-text-field__input {
  display: inline-block;
}

.mat-mdc-form-field .mat-mdc-text-field-wrapper.mdc-text-field .mdc-notched-outline__notch {
  padding-top: 0;
}

.mat-mdc-form-field.mat-mdc-form-field.mat-mdc-form-field.mat-mdc-form-field.mat-mdc-form-field.mat-mdc-form-field .mdc-notched-outline__notch {
  border-left: 1px solid transparent;
}

[dir=rtl] .mat-mdc-form-field.mat-mdc-form-field.mat-mdc-form-field.mat-mdc-form-field.mat-mdc-form-field.mat-mdc-form-field .mdc-notched-outline__notch {
  border-left: none;
  border-right: 1px solid transparent;
}

.mat-mdc-form-field-infix {
  min-height: var(--%NS%mat-form-field-container-height, 56px);
  padding-top: var(--%NS%mat-form-field-filled-with-label-container-padding-top, 24px);
  padding-bottom: var(--%NS%mat-form-field-filled-with-label-container-padding-bottom, 8px);
}
.mdc-text-field--outlined .mat-mdc-form-field-infix, .mdc-text-field--no-label .mat-mdc-form-field-infix {
  padding-top: var(--%NS%mat-form-field-container-vertical-padding, 16px);
  padding-bottom: var(--%NS%mat-form-field-container-vertical-padding, 16px);
}

.mat-mdc-text-field-wrapper .mat-mdc-form-field-flex .mat-mdc-floating-label {
  top: calc(var(--%NS%mat-form-field-container-height, 56px) / 2);
}

.mdc-text-field--filled .mat-mdc-floating-label {
  display: var(--%NS%mat-form-field-filled-label-display, block);
}

.mat-mdc-text-field-wrapper.mdc-text-field--outlined .mdc-notched-outline--upgraded .mdc-floating-label--float-above {
  --%NS%mat-mdc-form-field-label-transform: translateY(calc(calc(6.75px + var(--%NS%mat-form-field-container-height, 56px) / 2) * -1))
    scale(var(--%NS%mat-mdc-form-field-floating-label-scale, 0.75));
  transform: var(--%NS%mat-mdc-form-field-label-transform);
}

@keyframes _mat-form-field-subscript-animation {
  from {
    opacity: 0;
    transform: translateY(-5px);
  }
  to {
    opacity: 1;
    transform: translateY(0);
  }
}
.mat-mdc-form-field-subscript-wrapper {
  box-sizing: border-box;
  width: 100%;
  position: relative;
}

.mat-mdc-form-field-hint-wrapper,
.mat-mdc-form-field-error-wrapper {
  position: absolute;
  top: 0;
  left: 0;
  right: 0;
  padding: 0 16px;
  opacity: 1;
  transform: translateY(0);
  animation: _mat-form-field-subscript-animation 0ms cubic-bezier(0.55, 0, 0.55, 0.2);
}

.mat-mdc-form-field-subscript-dynamic-size .mat-mdc-form-field-hint-wrapper,
.mat-mdc-form-field-subscript-dynamic-size .mat-mdc-form-field-error-wrapper {
  position: static;
}

.mat-mdc-form-field-bottom-align::before {
  content: "";
  display: inline-block;
  height: 16px;
}

.mat-mdc-form-field-bottom-align.mat-mdc-form-field-subscript-dynamic-size::before {
  content: unset;
}

.mat-mdc-form-field-hint-end {
  order: 1;
}

.mat-mdc-form-field-hint-wrapper {
  display: flex;
}

.mat-mdc-form-field-hint-spacer {
  flex: 1 0 1em;
}

.mat-mdc-form-field-error {
  display: block;
  color: var(--%NS%mat-form-field-error-text-color, var(--%NS%mat-sys-error));
}

.mat-mdc-form-field-subscript-wrapper,
.mat-mdc-form-field-bottom-align::before {
  -moz-osx-font-smoothing: grayscale;
  -webkit-font-smoothing: antialiased;
  font-family: var(--%NS%mat-form-field-subscript-text-font, var(--%NS%mat-sys-body-small-font));
  line-height: var(--%NS%mat-form-field-subscript-text-line-height, var(--%NS%mat-sys-body-small-line-height));
  font-size: var(--%NS%mat-form-field-subscript-text-size, var(--%NS%mat-sys-body-small-size));
  letter-spacing: var(--%NS%mat-form-field-subscript-text-tracking, var(--%NS%mat-sys-body-small-tracking));
  font-weight: var(--%NS%mat-form-field-subscript-text-weight, var(--%NS%mat-sys-body-small-weight));
}

.mat-mdc-form-field-focus-overlay {
  top: 0;
  left: 0;
  right: 0;
  bottom: 0;
  position: absolute;
  opacity: 0;
  pointer-events: none;
  background-color: var(--%NS%mat-form-field-state-layer-color, var(--%NS%mat-sys-on-surface));
}
.mat-mdc-text-field-wrapper:hover .mat-mdc-form-field-focus-overlay {
  opacity: var(--%NS%mat-form-field-hover-state-layer-opacity, var(--%NS%mat-sys-hover-state-layer-opacity));
}
.mat-mdc-form-field.mat-focused .mat-mdc-form-field-focus-overlay {
  opacity: var(--%NS%mat-form-field-focus-state-layer-opacity, 0);
}

select.mat-mdc-form-field-input-control {
  -moz-appearance: none;
  -webkit-appearance: none;
  background-color: transparent;
  display: inline-flex;
  box-sizing: border-box;
}
select.mat-mdc-form-field-input-control:not(:disabled) {
  cursor: pointer;
}
select.mat-mdc-form-field-input-control:not(.mat-mdc-native-select-inline) option {
  color: var(--%NS%mat-form-field-select-option-text-color, var(--%NS%mat-sys-neutral10));
}
select.mat-mdc-form-field-input-control:not(.mat-mdc-native-select-inline) option:disabled {
  color: var(--%NS%mat-form-field-select-disabled-option-text-color, color-mix(in srgb, var(--%NS%mat-sys-neutral10) 38%, transparent));
}

.mat-mdc-form-field-type-mat-native-select .mat-mdc-form-field-infix::after {
  content: "";
  width: 0;
  height: 0;
  border-left: 5px solid transparent;
  border-right: 5px solid transparent;
  border-top: 5px solid;
  position: absolute;
  right: 0;
  top: 50%;
  margin-top: -2.5px;
  pointer-events: none;
  color: var(--%NS%mat-form-field-enabled-select-arrow-color, var(--%NS%mat-sys-on-surface-variant));
}
[dir=rtl] .mat-mdc-form-field-type-mat-native-select .mat-mdc-form-field-infix::after {
  right: auto;
  left: 0;
}
.mat-mdc-form-field-type-mat-native-select.mat-focused .mat-mdc-form-field-infix::after {
  color: var(--%NS%mat-form-field-focus-select-arrow-color, var(--%NS%mat-sys-primary));
}
.mat-mdc-form-field-type-mat-native-select.mat-form-field-disabled .mat-mdc-form-field-infix::after {
  color: var(--%NS%mat-form-field-disabled-select-arrow-color, color-mix(in srgb, var(--%NS%mat-sys-on-surface) 38%, transparent));
}
.mat-mdc-form-field-type-mat-native-select .mat-mdc-form-field-input-control {
  padding-right: 15px;
}
[dir=rtl] .mat-mdc-form-field-type-mat-native-select .mat-mdc-form-field-input-control {
  padding-right: 0;
  padding-left: 15px;
}

@media (forced-colors: active) {
  .mat-form-field-appearance-fill .mat-mdc-text-field-wrapper {
    outline: solid 1px;
  }
}
@media (forced-colors: active) {
  .mat-form-field-appearance-fill.mat-form-field-disabled .mat-mdc-text-field-wrapper {
    outline-color: GrayText;
  }
}

@media (forced-colors: active) {
  .mat-form-field-appearance-fill.mat-focused .mat-mdc-text-field-wrapper {
    outline: dashed 3px;
  }
}

@media (forced-colors: active) {
  .mat-mdc-form-field.mat-focused .mdc-notched-outline {
    border: dashed 3px;
  }
}

.mat-mdc-form-field-input-control[type=date], .mat-mdc-form-field-input-control[type=datetime], .mat-mdc-form-field-input-control[type=datetime-local], .mat-mdc-form-field-input-control[type=month], .mat-mdc-form-field-input-control[type=week], .mat-mdc-form-field-input-control[type=time] {
  line-height: 1;
}
.mat-mdc-form-field-input-control::-webkit-datetime-edit {
  line-height: 1;
  padding: 0;
  margin-bottom: -2px;
}

.mat-mdc-form-field {
  --%NS%mat-mdc-form-field-floating-label-scale: 0.75;
  display: inline-flex;
  flex-direction: column;
  min-width: 0;
  text-align: left;
  -moz-osx-font-smoothing: grayscale;
  -webkit-font-smoothing: antialiased;
  font-family: var(--%NS%mat-form-field-container-text-font, var(--%NS%mat-sys-body-large-font));
  line-height: var(--%NS%mat-form-field-container-text-line-height, var(--%NS%mat-sys-body-large-line-height));
  font-size: var(--%NS%mat-form-field-container-text-size, var(--%NS%mat-sys-body-large-size));
  letter-spacing: var(--%NS%mat-form-field-container-text-tracking, var(--%NS%mat-sys-body-large-tracking));
  font-weight: var(--%NS%mat-form-field-container-text-weight, var(--%NS%mat-sys-body-large-weight));
}
.mat-mdc-form-field .mdc-text-field--outlined .mdc-floating-label--float-above {
  font-size: calc(var(--%NS%mat-form-field-outlined-label-text-populated-size) * var(--%NS%mat-mdc-form-field-floating-label-scale));
}
.mat-mdc-form-field .mdc-text-field--outlined .mdc-notched-outline--upgraded .mdc-floating-label--float-above {
  font-size: var(--%NS%mat-form-field-outlined-label-text-populated-size);
}
[dir=rtl] .mat-mdc-form-field {
  text-align: right;
}

.mat-mdc-form-field-flex {
  display: inline-flex;
  align-items: baseline;
  box-sizing: border-box;
  width: 100%;
}

.mat-mdc-text-field-wrapper {
  width: 100%;
  z-index: 0;
}

.mat-mdc-form-field-icon-prefix,
.mat-mdc-form-field-icon-suffix {
  align-self: center;
  line-height: 0;
  pointer-events: auto;
  position: relative;
  z-index: 1;
}
.mat-mdc-form-field-icon-prefix > .mat-icon,
.mat-mdc-form-field-icon-suffix > .mat-icon {
  padding: 0 12px;
  box-sizing: content-box;
}

.mat-mdc-form-field-icon-prefix {
  color: var(--%NS%mat-form-field-leading-icon-color, var(--%NS%mat-sys-on-surface-variant));
}
.mat-form-field-disabled .mat-mdc-form-field-icon-prefix {
  color: var(--%NS%mat-form-field-disabled-leading-icon-color, color-mix(in srgb, var(--%NS%mat-sys-on-surface) 38%, transparent));
}

.mat-mdc-form-field-icon-suffix {
  color: var(--%NS%mat-form-field-trailing-icon-color, var(--%NS%mat-sys-on-surface-variant));
}
.mat-form-field-disabled .mat-mdc-form-field-icon-suffix {
  color: var(--%NS%mat-form-field-disabled-trailing-icon-color, color-mix(in srgb, var(--%NS%mat-sys-on-surface) 38%, transparent));
}
.mat-form-field-invalid .mat-mdc-form-field-icon-suffix {
  color: var(--%NS%mat-form-field-error-trailing-icon-color, var(--%NS%mat-sys-error));
}
.mat-form-field-invalid:not(.mat-focused):not(.mat-form-field-disabled) .mat-mdc-text-field-wrapper:hover .mat-mdc-form-field-icon-suffix {
  color: var(--%NS%mat-form-field-error-hover-trailing-icon-color, var(--%NS%mat-sys-on-error-container));
}
.mat-form-field-invalid.mat-focused .mat-mdc-text-field-wrapper .mat-mdc-form-field-icon-suffix {
  color: var(--%NS%mat-form-field-error-focus-trailing-icon-color, var(--%NS%mat-sys-error));
}

.mat-mdc-form-field-icon-prefix,
[dir=rtl] .mat-mdc-form-field-icon-suffix {
  padding: 0 4px 0 0;
}

.mat-mdc-form-field-icon-suffix,
[dir=rtl] .mat-mdc-form-field-icon-prefix {
  padding: 0 0 0 4px;
}

.mat-mdc-form-field-subscript-wrapper .mat-icon,
.mat-mdc-form-field label .mat-icon {
  width: 1em;
  height: 1em;
  font-size: inherit;
}

.mat-mdc-form-field-infix {
  flex: auto;
  min-width: 0;
  width: 180px;
  position: relative;
  box-sizing: border-box;
}
.mat-mdc-form-field-infix:has(textarea[cols]) {
  width: auto;
}

.mat-mdc-form-field .mdc-notched-outline__notch {
  margin-left: -1px;
  -webkit-clip-path: inset(-9em -999em -9em 1px);
  clip-path: inset(-9em -999em -9em 1px);
}
[dir=rtl] .mat-mdc-form-field .mdc-notched-outline__notch {
  margin-left: 0;
  margin-right: -1px;
  -webkit-clip-path: inset(-9em 1px -9em -999em);
  clip-path: inset(-9em 1px -9em -999em);
}

.mat-mdc-form-field.mat-form-field-animations-enabled .mdc-floating-label {
  transition: transform 150ms cubic-bezier(0.4, 0, 0.2, 1), color 150ms cubic-bezier(0.4, 0, 0.2, 1);
}
.mat-mdc-form-field.mat-form-field-animations-enabled .mdc-text-field__input {
  transition: opacity 150ms cubic-bezier(0.4, 0, 0.2, 1);
}
.mat-mdc-form-field.mat-form-field-animations-enabled .mdc-text-field__input::placeholder {
  transition: opacity 67ms cubic-bezier(0.4, 0, 0.2, 1);
}
.mat-mdc-form-field.mat-form-field-animations-enabled .mdc-text-field__input::-moz-placeholder {
  transition: opacity 67ms cubic-bezier(0.4, 0, 0.2, 1);
}
.mat-mdc-form-field.mat-form-field-animations-enabled .mdc-text-field__input::-webkit-input-placeholder {
  transition: opacity 67ms cubic-bezier(0.4, 0, 0.2, 1);
}
.mat-mdc-form-field.mat-form-field-animations-enabled .mdc-text-field__input:-ms-input-placeholder {
  transition: opacity 67ms cubic-bezier(0.4, 0, 0.2, 1);
}
.mat-mdc-form-field.mat-form-field-animations-enabled.mdc-text-field--no-label .mdc-text-field__input::placeholder, .mat-mdc-form-field.mat-form-field-animations-enabled.mdc-text-field--focused .mdc-text-field__input::placeholder {
  transition-delay: 40ms;
  transition-duration: 110ms;
}
.mat-mdc-form-field.mat-form-field-animations-enabled.mdc-text-field--no-label .mdc-text-field__input::-moz-placeholder, .mat-mdc-form-field.mat-form-field-animations-enabled.mdc-text-field--focused .mdc-text-field__input::-moz-placeholder {
  transition-delay: 40ms;
  transition-duration: 110ms;
}
.mat-mdc-form-field.mat-form-field-animations-enabled.mdc-text-field--no-label .mdc-text-field__input::-webkit-input-placeholder, .mat-mdc-form-field.mat-form-field-animations-enabled.mdc-text-field--focused .mdc-text-field__input::-webkit-input-placeholder {
  transition-delay: 40ms;
  transition-duration: 110ms;
}
.mat-mdc-form-field.mat-form-field-animations-enabled.mdc-text-field--no-label .mdc-text-field__input:-ms-input-placeholder, .mat-mdc-form-field.mat-form-field-animations-enabled.mdc-text-field--focused .mdc-text-field__input:-ms-input-placeholder {
  transition-delay: 40ms;
  transition-duration: 110ms;
}
.mat-mdc-form-field.mat-form-field-animations-enabled .mdc-text-field--%NS%filled:not(.mdc-ripple-upgraded):focus .mdc-text-field__ripple::before {
  transition-duration: 75ms;
}
.mat-mdc-form-field.mat-form-field-animations-enabled .mdc-line-ripple::after {
  transition: transform 180ms cubic-bezier(0.4, 0, 0.2, 1), opacity 180ms cubic-bezier(0.4, 0, 0.2, 1);
}
.mat-mdc-form-field.mat-form-field-animations-enabled .mat-mdc-form-field-hint-wrapper,
.mat-mdc-form-field.mat-form-field-animations-enabled .mat-mdc-form-field-error-wrapper {
  animation-duration: 300ms;
}

.mdc-notched-outline .mdc-floating-label {
  max-width: calc(100% + 1px);
}

.mdc-notched-outline--upgraded .mdc-floating-label--float-above {
  max-width: calc(133.3333333333% + 1px);
}
`],encapsulation:2})})()}return t})();var Xf=new g("mat-chips-default-options",{providedIn:"root",factory:()=>({separatorKeyCodes:[13]})}),Ex=new g("MatChipAvatar"),Sx=new g("MatChipLeadingIcon"),Dx=new g("MatChipTrailingIcon"),Ix=new g("MatChipEdit"),Mx=new g("MatChipRemove"),Qf=new g("MatChip"),Tx=(()=>{class t{_elementRef=m(H);_parentChip=m(Qf);_isPrimary=!0;_isLeading=!1;get disabled(){return this._disabled||this._parentChip?.disabled||!1}set disabled(e){this._disabled=e}_disabled=!1;tabIndex=-1;_allowFocusWhenDisabled=!1;_getDisabledAttribute(){return this.disabled&&!this._allowFocusWhenDisabled?"":null}constructor(){m(mt).load(wa),this._elementRef.nativeElement.nodeName==="BUTTON"&&this._elementRef.nativeElement.setAttribute("type","button")}focus(){this._elementRef.nativeElement.focus()}static \u0275fac=function(i){return new(i||t)};static \u0275dir=L({type:t,selectors:[["","matChipContent",""]],hostAttrs:[1,"mat-mdc-chip-action","mdc-evolution-chip__action","mdc-evolution-chip__action--presentational"],hostVars:8,hostBindings:function(i,r){i&2&&(we("disabled",r._getDisabledAttribute())("aria-disabled",r.disabled),ae("mdc-evolution-chip__action--primary",r._isPrimary)("mdc-evolution-chip__action--secondary",!r._isPrimary)("mdc-evolution-chip__action--trailing",!r._isPrimary&&!r._isLeading))},inputs:{disabled:[2,"disabled","disabled",he],tabIndex:[2,"tabIndex","tabIndex",e=>e==null?-1:ra(e)],_allowFocusWhenDisabled:"_allowFocusWhenDisabled"}})}return t})(),Ax=(()=>{class t extends Tx{_getTabindex(){return this.disabled&&!this._allowFocusWhenDisabled?null:this.tabIndex.toString()}_handleClick(e){!this.disabled&&this._isPrimary&&(e.preventDefault(),this._parentChip._handlePrimaryActionInteraction())}_handleKeydown(e){(e.keyCode===13||e.keyCode===32)&&!this.disabled&&this._isPrimary&&!this._parentChip._isEditing&&(e.preventDefault(),this._parentChip._handlePrimaryActionInteraction())}static \u0275fac=(()=>{let e;return function(r){return(e||(e=Mt(t)))(r||t)}})();static \u0275dir=L({type:t,selectors:[["","matChipAction",""]],hostVars:3,hostBindings:function(i,r){i&1&&me("click",function(a){return r._handleClick(a)})("keydown",function(a){return r._handleKeydown(a)}),i&2&&(we("tabindex",r._getTabindex()),ae("mdc-evolution-chip__action--presentational",!1))},features:[Ie]})}return t})();var Kf=(()=>{class t{_changeDetectorRef=m(yt);_elementRef=m(H);_tagName=m(gw);_ngZone=m(k);_focusMonitor=m(Wi);_globalRippleOptions=m(Tl,{optional:!0});_document=m(D);_onFocus=new x;_onBlur=new x;_isBasicChip=!1;role=null;_hasFocusInternal=!1;_pendingFocus=!1;_actionChanges;_animationsDisabled=wt();_allAvatars;_allLeadingIcons;_allTrailingIcons;_allEditIcons;_allRemoveIcons;_hasFocus(){return this._hasFocusInternal}id=m(_t).getId("mat-mdc-chip-");ariaLabel=null;ariaDescription=null;_chipListDisabled=!1;_hadFocusOnRemove=!1;_textElement;get value(){return this._value!==void 0?this._value:this._textElement.textContent.trim()}set value(e){this._value=e}_value;color;removable=!0;highlighted=!1;disableRipple=!1;get disabled(){return this._disabled||this._chipListDisabled}set disabled(e){this._disabled=e}_disabled=!1;removed=new _e;destroyed=new _e;basicChipAttrName="mat-basic-chip";avatar;leadingIcon;editIcon;trailingIcon;removeIcon;primaryAction;_rippleLoader=m(kl);_injector=m(B);constructor(){let e=m(mt);e.load(wa),e.load(va),this._monitorFocus(),this._rippleLoader?.configureRipple(this._elementRef.nativeElement,{className:"mat-mdc-chip-ripple",disabled:this._isRippleDisabled()})}ngOnInit(){this._isBasicChip=this._elementRef.nativeElement.hasAttribute(this.basicChipAttrName)||this._tagName.toLowerCase()===this.basicChipAttrName}ngAfterViewInit(){this._textElement=this._elementRef.nativeElement.querySelector(".mat-mdc-chip-action-label"),this._pendingFocus&&(this._pendingFocus=!1,this.focus())}ngAfterContentInit(){this._actionChanges=sr(this._allAvatars.changes,this._allLeadingIcons.changes,this._allTrailingIcons.changes,this._allEditIcons.changes,this._allRemoveIcons.changes).subscribe(()=>this._changeDetectorRef.markForCheck())}ngDoCheck(){this._rippleLoader.setDisabled(this._elementRef.nativeElement,this._isRippleDisabled())}ngOnDestroy(){this.destroyed.emit({chip:this}),this.destroyed.complete(),this._focusMonitor.stopMonitoring(this._elementRef),this._rippleLoader?.destroyRipple(this._elementRef.nativeElement),this._actionChanges?.unsubscribe()}remove(){this.removable&&(this._hadFocusOnRemove=this._hasFocus(),this.removed.emit({chip:this}))}_isRippleDisabled(){return this.disabled||this.disableRipple||this._animationsDisabled||this._isBasicChip||!this._hasInteractiveActions()||!!this._globalRippleOptions?.disabled}_hasLeadingGraphic(){return!!(this.leadingIcon||this.avatar)}_hasTrailingIcon(){return!!(this.trailingIcon||this.removeIcon)}_handleKeydown(e){(e.keyCode===8&&!e.repeat||e.keyCode===46)&&(e.preventDefault(),this.remove())}focus(){this.disabled||(this.primaryAction?this.primaryAction.focus():this._pendingFocus=!0)}_getSourceAction(e){return this._getActions().find(i=>{let r=i._elementRef.nativeElement;return r===e||r.contains(e)})}_getActions(){let e=[];return this.editIcon&&e.push(this.editIcon),this.primaryAction&&e.push(this.primaryAction),this.removeIcon&&e.push(this.removeIcon),e}_handlePrimaryActionInteraction(){}_hasInteractiveActions(){return this._getActions().length>0}_edit(e){}_monitorFocus(){this._focusMonitor.monitor(this._elementRef,!0).subscribe(e=>{let i=e!==null;i!==this._hasFocusInternal&&(this._hasFocusInternal=i,i?this._onFocus.next({chip:this}):(this._changeDetectorRef.markForCheck(),setTimeout(()=>this._ngZone.run(()=>this._onBlur.next({chip:this})))))})}static \u0275fac=function(i){return new(i||t)};static \u0275cmp=(function(){let e=["*",[["mat-chip-avatar"],["","matChipAvatar",""],["mat-chip-leading-icon"],["","matChipLeadingIcon",""]],[["mat-chip-trailing-icon"],["","matChipRemove",""],["","matChipTrailingIcon",""]]],i=["*","mat-chip-avatar, [matChipAvatar], mat-chip-leading-icon, [matChipLeadingIcon]","mat-chip-trailing-icon,[matChipRemove],[matChipTrailingIcon]"];function r(a,s){a&1&&(w(0,"span",3),re(1,1),C())}function o(a,s){a&1&&(w(0,"span",7),re(1,2),C())}return Q({type:t,selectors:[["mat-basic-chip"],["","mat-basic-chip",""],["mat-chip"],["","mat-chip",""]],contentQueries:function(s,c,l){if(s&1&&ni(l,Ex,5)(l,Sx,5)(l,Ix,5)(l,Dx,5)(l,Mx,5)(l,Ex,5)(l,Sx,5)(l,Dx,5)(l,Ix,5)(l,Mx,5),s&2){let d;J(d=ee())&&(c.avatar=d.first),J(d=ee())&&(c.leadingIcon=d.first),J(d=ee())&&(c.editIcon=d.first),J(d=ee())&&(c.trailingIcon=d.first),J(d=ee())&&(c.removeIcon=d.first),J(d=ee())&&(c._allAvatars=d),J(d=ee())&&(c._allLeadingIcons=d),J(d=ee())&&(c._allTrailingIcons=d),J(d=ee())&&(c._allEditIcons=d),J(d=ee())&&(c._allRemoveIcons=d)}},viewQuery:function(s,c){if(s&1&&Ut(Ax,5),s&2){let l;J(l=ee())&&(c.primaryAction=l.first)}},hostAttrs:[1,"mat-mdc-chip"],hostVars:33,hostBindings:function(s,c){s&1&&me("keydown",function(d){return c._handleKeydown(d)}),s&2&&(hn("id",c.id),we("role",c.role)("aria-label",c.ariaLabel),Rn("mat-"+(c.color||"primary")),ae("mdc-evolution-chip",!c._isBasicChip)("mdc-evolution-chip--disabled",c.disabled)("mdc-evolution-chip--with-trailing-action",c._hasTrailingIcon())("mdc-evolution-chip--with-primary-graphic",c._hasLeadingGraphic())("mdc-evolution-chip--with-primary-icon",c.leadingIcon||c.avatar)("mdc-evolution-chip--with-avatar",c.avatar)("mat-mdc-chip-with-avatar",c.avatar)("mat-mdc-chip-with-leading-icon",c.leadingIcon)("mat-mdc-chip-highlighted",c.highlighted)("mat-mdc-chip-disabled",c.disabled)("mat-mdc-basic-chip",c._isBasicChip)("mat-mdc-standard-chip",!c._isBasicChip)("mat-mdc-chip-with-trailing-icon",c._hasTrailingIcon())("_mat-animation-noopable",c._animationsDisabled))},inputs:{role:"role",id:"id",ariaLabel:[0,"aria-label","ariaLabel"],ariaDescription:[0,"aria-description","ariaDescription"],value:"value",color:"color",removable:[2,"removable","removable",he],highlighted:[2,"highlighted","highlighted",he],disableRipple:[2,"disableRipple","disableRipple",he],disabled:[2,"disabled","disabled",he]},outputs:{removed:"removed",destroyed:"destroyed"},exportAs:["matChip"],features:[Qe([{provide:Qf,useExisting:t}])],ngContentSelectors:i,decls:9,vars:2,consts:[[1,"mat-mdc-chip-focus-overlay"],[1,"mdc-evolution-chip__cell","mdc-evolution-chip__cell--primary"],["matChipContent",""],[1,"mdc-evolution-chip__graphic","mat-mdc-chip-graphic"],[1,"mdc-evolution-chip__text-label","mat-mdc-chip-action-label"],[1,"mat-mdc-chip-primary-focus-indicator","mat-focus-indicator"],[1,"mat-mdc-chip-touch-target"],[1,"mdc-evolution-chip__cell","mdc-evolution-chip__cell--trailing"]],template:function(s,c){s&1&&(Xe(e),Ke(0,"span",0),w(1,"span",1)(2,"span",2),le(3,r,2,0,"span",3),w(4,"span",4),re(5),Ke(6,"span",5),C(),Ke(7,"span",6),C()(),le(8,o,2,0,"span",7)),s&2&&(A(3),de(c._hasLeadingGraphic()?3:-1),A(5),de(c._hasTrailingIcon()?8:-1))},dependencies:[Tx],styles:[`.mdc-evolution-chip,
.mdc-evolution-chip__cell,
.mdc-evolution-chip__action {
  display: inline-flex;
  align-items: center;
}

.mdc-evolution-chip {
  position: relative;
  max-width: 100%;
}

.mat-mdc-chip-touch-target {
  position: absolute;
  top: 50%;
  left: 0;
  right: 0;
  height: 48px;
  transform: translateY(-50%);
  display: var(--%NS%mat-chip-touch-target-display, block);
  pointer-events: auto;
}

.mdc-evolution-chip__cell,
.mdc-evolution-chip__action {
  height: 100%;
}

.mdc-evolution-chip__cell--primary {
  flex-basis: 100%;
  overflow-x: hidden;
}

.mdc-evolution-chip__cell--trailing {
  flex: 1 0 auto;
}

.mdc-evolution-chip__action {
  align-items: center;
  background: none;
  border: none;
  box-sizing: content-box;
  cursor: pointer;
  display: inline-flex;
  justify-content: center;
  outline: none;
  padding: 0;
  text-decoration: none;
  color: inherit;
}

.mdc-evolution-chip__action--presentational {
  cursor: auto;
}

.mdc-evolution-chip--disabled,
.mdc-evolution-chip__action:disabled {
  pointer-events: none;
}
@media (forced-colors: active) {
  .mdc-evolution-chip--disabled,
  .mdc-evolution-chip__action:disabled {
    forced-color-adjust: none;
  }
}

.mdc-evolution-chip__action--primary {
  font: inherit;
  letter-spacing: inherit;
  white-space: inherit;
  overflow-x: hidden;
}
.mat-mdc-standard-chip .mdc-evolution-chip__action--%NS%primary::before {
  border-width: var(--%NS%mat-chip-outline-width, 1px);
  border-radius: var(--%NS%mat-chip-container-shape-radius, 8px);
  box-sizing: border-box;
  content: "";
  height: 100%;
  left: 0;
  position: absolute;
  pointer-events: none;
  top: 0;
  width: 100%;
  z-index: 1;
  border-style: solid;
}
.mat-mdc-standard-chip .mdc-evolution-chip__action--primary {
  padding-left: 12px;
  padding-right: 12px;
}
.mat-mdc-standard-chip.mdc-evolution-chip--with-primary-graphic .mdc-evolution-chip__action--primary {
  padding-left: 0;
  padding-right: 12px;
}
[dir=rtl] .mat-mdc-standard-chip.mdc-evolution-chip--with-primary-graphic .mdc-evolution-chip__action--primary {
  padding-left: 12px;
  padding-right: 0;
}
.mat-mdc-standard-chip:not(.mdc-evolution-chip--disabled) .mdc-evolution-chip__action--%NS%primary::before {
  border-color: var(--%NS%mat-chip-outline-color, var(--%NS%mat-sys-outline));
}
.mdc-evolution-chip__action--%NS%primary:not(.mdc-evolution-chip__action--presentational):not(.mdc-ripple-upgraded):focus::before {
  border-color: var(--%NS%mat-chip-focus-outline-color, var(--%NS%mat-sys-on-surface-variant));
}
.mat-mdc-standard-chip.mdc-evolution-chip--disabled .mdc-evolution-chip__action--%NS%primary::before {
  border-color: var(--%NS%mat-chip-disabled-outline-color, color-mix(in srgb, var(--%NS%mat-sys-on-surface) 12%, transparent));
}
.mat-mdc-standard-chip.mdc-evolution-chip--selected .mdc-evolution-chip__action--%NS%primary::before {
  border-width: var(--%NS%mat-chip-flat-selected-outline-width, 0);
}
.mat-mdc-basic-chip .mdc-evolution-chip__action--primary {
  font: inherit;
}
.mat-mdc-standard-chip.mdc-evolution-chip--with-leading-action .mdc-evolution-chip__action--primary {
  padding-left: 0;
  padding-right: 12px;
}
[dir=rtl] .mat-mdc-standard-chip.mdc-evolution-chip--with-leading-action .mdc-evolution-chip__action--primary {
  padding-left: 12px;
  padding-right: 0;
}
.mat-mdc-standard-chip.mdc-evolution-chip--with-trailing-action .mdc-evolution-chip__action--primary {
  padding-left: 12px;
  padding-right: 0;
}
[dir=rtl] .mat-mdc-standard-chip.mdc-evolution-chip--with-trailing-action .mdc-evolution-chip__action--primary {
  padding-left: 0;
  padding-right: 12px;
}
.mat-mdc-standard-chip.mdc-evolution-chip--with-leading-action.mdc-evolution-chip--with-trailing-action .mdc-evolution-chip__action--primary {
  padding-left: 0;
  padding-right: 0;
}
.mat-mdc-standard-chip.mdc-evolution-chip--with-primary-graphic.mdc-evolution-chip--with-trailing-action .mdc-evolution-chip__action--primary {
  padding-left: 0;
  padding-right: 0;
}
[dir=rtl] .mat-mdc-standard-chip.mdc-evolution-chip--with-primary-graphic.mdc-evolution-chip--with-trailing-action .mdc-evolution-chip__action--primary {
  padding-left: 0;
  padding-right: 0;
}
.mdc-evolution-chip--with-avatar.mdc-evolution-chip--with-primary-graphic .mdc-evolution-chip__action--primary {
  padding-left: 0;
  padding-right: 12px;
}
[dir=rtl] .mdc-evolution-chip--with-avatar.mdc-evolution-chip--with-primary-graphic .mdc-evolution-chip__action--primary {
  padding-left: 12px;
  padding-right: 0;
}
.mdc-evolution-chip--with-avatar.mdc-evolution-chip--with-primary-graphic.mdc-evolution-chip--with-trailing-action .mdc-evolution-chip__action--primary {
  padding-left: 0;
  padding-right: 0;
}
[dir=rtl] .mdc-evolution-chip--with-avatar.mdc-evolution-chip--with-primary-graphic.mdc-evolution-chip--with-trailing-action .mdc-evolution-chip__action--primary {
  padding-left: 0;
  padding-right: 0;
}

.mdc-evolution-chip__action--secondary {
  position: relative;
  overflow: visible;
}
.mat-mdc-standard-chip:not(.mdc-evolution-chip--disabled) .mdc-evolution-chip__action--secondary {
  color: var(--%NS%mat-chip-with-trailing-icon-trailing-icon-color, var(--%NS%mat-sys-on-surface-variant));
}
.mat-mdc-standard-chip.mdc-evolution-chip--disabled .mdc-evolution-chip__action--secondary {
  color: var(--%NS%mat-chip-with-trailing-icon-disabled-trailing-icon-color, var(--%NS%mat-sys-on-surface));
}
.mat-mdc-standard-chip.mdc-evolution-chip--with-trailing-action .mdc-evolution-chip__action--secondary, .mat-mdc-standard-chip.mdc-evolution-chip--with-leading-action .mdc-evolution-chip__action--secondary {
  padding-left: 8px;
  padding-right: 8px;
}
.mat-mdc-standard-chip.mdc-evolution-chip--with-primary-graphic.mdc-evolution-chip--with-trailing-action .mdc-evolution-chip__action--secondary, .mat-mdc-standard-chip.mdc-evolution-chip--with-primary-graphic.mdc-evolution-chip--with-leading-action .mdc-evolution-chip__action--secondary {
  padding-left: 8px;
  padding-right: 8px;
}
.mdc-evolution-chip--with-avatar.mdc-evolution-chip--with-primary-graphic.mdc-evolution-chip--with-trailing-action .mdc-evolution-chip__action--secondary, .mdc-evolution-chip--with-avatar.mdc-evolution-chip--with-primary-graphic.mdc-evolution-chip--with-leading-action .mdc-evolution-chip__action--secondary {
  padding-left: 8px;
  padding-right: 8px;
}
[dir=rtl] .mdc-evolution-chip--with-avatar.mdc-evolution-chip--with-primary-graphic.mdc-evolution-chip--with-trailing-action .mdc-evolution-chip__action--secondary, [dir=rtl] .mdc-evolution-chip--with-avatar.mdc-evolution-chip--with-primary-graphic.mdc-evolution-chip--with-leading-action .mdc-evolution-chip__action--secondary {
  padding-left: 8px;
  padding-right: 8px;
}

.mdc-evolution-chip__text-label {
  -webkit-user-select: none;
  user-select: none;
  white-space: nowrap;
  text-overflow: ellipsis;
  overflow: hidden;
}
.mat-mdc-standard-chip .mdc-evolution-chip__text-label {
  font-family: var(--%NS%mat-chip-label-text-font, var(--%NS%mat-sys-label-large-font));
  line-height: var(--%NS%mat-chip-label-text-line-height, var(--%NS%mat-sys-label-large-line-height));
  font-size: var(--%NS%mat-chip-label-text-size, var(--%NS%mat-sys-label-large-size));
  font-weight: var(--%NS%mat-chip-label-text-weight, var(--%NS%mat-sys-label-large-weight));
  letter-spacing: var(--%NS%mat-chip-label-text-tracking, var(--%NS%mat-sys-label-large-tracking));
}
.mat-mdc-standard-chip:not(.mdc-evolution-chip--disabled) .mdc-evolution-chip__text-label {
  color: var(--%NS%mat-chip-label-text-color, var(--%NS%mat-sys-on-surface-variant));
}
.mat-mdc-standard-chip.mdc-evolution-chip--%NS%selected:not(.mdc-evolution-chip--disabled) .mdc-evolution-chip__text-label {
  color: var(--%NS%mat-chip-selected-label-text-color, var(--%NS%mat-sys-on-secondary-container));
}
.mat-mdc-standard-chip.mdc-evolution-chip--disabled .mdc-evolution-chip__text-label, .mat-mdc-standard-chip.mdc-evolution-chip--selected.mdc-evolution-chip--disabled .mdc-evolution-chip__text-label {
  color: var(--%NS%mat-chip-disabled-label-text-color, color-mix(in srgb, var(--%NS%mat-sys-on-surface) 38%, transparent));
}

.mdc-evolution-chip__graphic {
  align-items: center;
  display: inline-flex;
  justify-content: center;
  overflow: hidden;
  pointer-events: none;
  position: relative;
  flex: 1 0 auto;
}
.mat-mdc-standard-chip .mdc-evolution-chip__graphic {
  width: var(--%NS%mat-chip-with-avatar-avatar-size, 24px);
  height: var(--%NS%mat-chip-with-avatar-avatar-size, 24px);
  font-size: var(--%NS%mat-chip-with-avatar-avatar-size, 24px);
}
.mdc-evolution-chip--selecting .mdc-evolution-chip__graphic {
  transition: width 150ms 0ms cubic-bezier(0.4, 0, 0.2, 1);
}
.mdc-evolution-chip--%NS%selectable:not(.mdc-evolution-chip--selected):not(.mdc-evolution-chip--with-primary-icon) .mdc-evolution-chip__graphic {
  width: 0;
}
.mat-mdc-standard-chip.mdc-evolution-chip--with-primary-graphic .mdc-evolution-chip__graphic {
  padding-left: 6px;
  padding-right: 6px;
}
.mdc-evolution-chip--with-avatar.mdc-evolution-chip--with-primary-graphic .mdc-evolution-chip__graphic {
  padding-left: 4px;
  padding-right: 8px;
}
[dir=rtl] .mdc-evolution-chip--with-avatar.mdc-evolution-chip--with-primary-graphic .mdc-evolution-chip__graphic {
  padding-left: 8px;
  padding-right: 4px;
}
.mat-mdc-standard-chip.mdc-evolution-chip--with-primary-graphic.mdc-evolution-chip--with-trailing-action .mdc-evolution-chip__graphic {
  padding-left: 6px;
  padding-right: 6px;
}
.mdc-evolution-chip--with-avatar.mdc-evolution-chip--with-primary-graphic.mdc-evolution-chip--with-trailing-action .mdc-evolution-chip__graphic {
  padding-left: 4px;
  padding-right: 8px;
}
[dir=rtl] .mdc-evolution-chip--with-avatar.mdc-evolution-chip--with-primary-graphic.mdc-evolution-chip--with-trailing-action .mdc-evolution-chip__graphic {
  padding-left: 8px;
  padding-right: 4px;
}
.mdc-evolution-chip--with-avatar.mdc-evolution-chip--with-primary-graphic.mdc-evolution-chip--with-leading-action .mdc-evolution-chip__graphic {
  padding-left: 0;
}

.mdc-evolution-chip__checkmark {
  position: absolute;
  opacity: 0;
  top: 50%;
  left: 50%;
  height: 20px;
  width: 20px;
}
.mat-mdc-standard-chip:not(.mdc-evolution-chip--disabled) .mdc-evolution-chip__checkmark {
  color: var(--%NS%mat-chip-with-icon-selected-icon-color, var(--%NS%mat-sys-on-secondary-container));
}
.mat-mdc-standard-chip.mdc-evolution-chip--disabled .mdc-evolution-chip__checkmark {
  color: var(--%NS%mat-chip-with-icon-disabled-icon-color, var(--%NS%mat-sys-on-surface));
}
.mdc-evolution-chip--selecting .mdc-evolution-chip__checkmark {
  transition: transform 150ms 0ms cubic-bezier(0.4, 0, 0.2, 1);
  transform: translate(-75%, -50%);
}
.mdc-evolution-chip--selected .mdc-evolution-chip__checkmark {
  transform: translate(-50%, -50%);
  opacity: 1;
}

.mdc-evolution-chip__checkmark-svg {
  display: block;
}

.mdc-evolution-chip__checkmark-path {
  stroke-width: 2px;
  stroke-dasharray: 29.7833385;
  stroke-dashoffset: 29.7833385;
  stroke: currentColor;
}
.mdc-evolution-chip--selecting .mdc-evolution-chip__checkmark-path {
  transition: stroke-dashoffset 150ms 45ms cubic-bezier(0.4, 0, 0.2, 1);
}
.mdc-evolution-chip--selected .mdc-evolution-chip__checkmark-path {
  stroke-dashoffset: 0;
}
@media (forced-colors: active) {
  .mdc-evolution-chip__checkmark-path {
    stroke: CanvasText !important;
  }
}

.mat-mdc-standard-chip .mdc-evolution-chip__icon--trailing {
  height: 18px;
  width: 18px;
  font-size: 18px;
}
.mdc-evolution-chip--disabled .mdc-evolution-chip__icon--trailing.mat-mdc-chip-remove {
  opacity: calc(var(--%NS%mat-chip-trailing-action-opacity, 1) * var(--%NS%mat-chip-with-trailing-icon-disabled-trailing-icon-opacity, 0.38));
}
.mdc-evolution-chip--disabled .mdc-evolution-chip__icon--trailing.mat-mdc-chip-remove:focus {
  opacity: calc(var(--%NS%mat-chip-trailing-action-focus-opacity, 1) * var(--%NS%mat-chip-with-trailing-icon-disabled-trailing-icon-opacity, 0.38));
}

.mat-mdc-standard-chip {
  border-radius: var(--%NS%mat-chip-container-shape-radius, 8px);
  height: var(--%NS%mat-chip-container-height, 32px);
}
.mat-mdc-standard-chip:not(.mdc-evolution-chip--disabled) {
  background-color: var(--%NS%mat-chip-elevated-container-color, transparent);
}
.mat-mdc-standard-chip.mdc-evolution-chip--disabled {
  background-color: var(--%NS%mat-chip-elevated-disabled-container-color);
}
.mat-mdc-standard-chip.mdc-evolution-chip--%NS%selected:not(.mdc-evolution-chip--disabled) {
  background-color: var(--%NS%mat-chip-elevated-selected-container-color, var(--%NS%mat-sys-secondary-container));
}
.mat-mdc-standard-chip.mdc-evolution-chip--selected.mdc-evolution-chip--disabled {
  background-color: var(--%NS%mat-chip-flat-disabled-selected-container-color, color-mix(in srgb, var(--%NS%mat-sys-on-surface) 12%, transparent));
}
@media (forced-colors: active) {
  .mat-mdc-standard-chip {
    outline: solid 1px;
  }
}

.mat-mdc-standard-chip .mdc-evolution-chip__icon--primary {
  width: var(--%NS%mat-chip-with-icon-icon-size, 18px);
  height: var(--%NS%mat-chip-with-icon-icon-size, 18px);
  font-size: var(--%NS%mat-chip-with-icon-icon-size, 18px);
}
.mdc-evolution-chip--selected .mdc-evolution-chip__icon--primary {
  opacity: 0;
}
.mat-mdc-standard-chip:not(.mdc-evolution-chip--disabled) .mdc-evolution-chip__icon--primary {
  color: var(--%NS%mat-chip-with-icon-icon-color, var(--%NS%mat-sys-on-surface-variant));
}
.mat-mdc-standard-chip.mdc-evolution-chip--disabled .mdc-evolution-chip__icon--primary {
  color: var(--%NS%mat-chip-with-icon-disabled-icon-color, var(--%NS%mat-sys-on-surface));
}

.mat-mdc-chip-highlighted {
  --%NS%mat-chip-with-icon-icon-color: var(--%NS%mat-chip-with-icon-selected-icon-color, var(--%NS%mat-sys-on-secondary-container));
  --%NS%mat-chip-elevated-container-color: var(--%NS%mat-chip-elevated-selected-container-color, var(--%NS%mat-sys-secondary-container));
  --%NS%mat-chip-label-text-color: var(--%NS%mat-chip-selected-label-text-color, var(--%NS%mat-sys-on-secondary-container));
  --%NS%mat-chip-outline-width: var(--%NS%mat-chip-flat-selected-outline-width, 0);
}

.mat-mdc-chip-focus-overlay {
  background: var(--%NS%mat-chip-focus-state-layer-color, var(--%NS%mat-sys-on-surface-variant));
}
.mat-mdc-chip-selected .mat-mdc-chip-focus-overlay, .mat-mdc-chip-highlighted .mat-mdc-chip-focus-overlay {
  background: var(--%NS%mat-chip-selected-focus-state-layer-color, var(--%NS%mat-sys-on-secondary-container));
}
.mat-mdc-chip:hover .mat-mdc-chip-focus-overlay {
  background: var(--%NS%mat-chip-hover-state-layer-color, var(--%NS%mat-sys-on-surface-variant));
  opacity: var(--%NS%mat-chip-hover-state-layer-opacity, var(--%NS%mat-sys-hover-state-layer-opacity));
}
.mat-mdc-chip-focus-overlay .mat-mdc-chip-selected:hover, .mat-mdc-chip-highlighted:hover .mat-mdc-chip-focus-overlay {
  background: var(--%NS%mat-chip-selected-hover-state-layer-color, var(--%NS%mat-sys-on-secondary-container));
  opacity: var(--%NS%mat-chip-selected-hover-state-layer-opacity, var(--%NS%mat-sys-hover-state-layer-opacity));
}
.mat-mdc-chip.cdk-focused .mat-mdc-chip-focus-overlay {
  background: var(--%NS%mat-chip-focus-state-layer-color, var(--%NS%mat-sys-on-surface-variant));
  opacity: var(--%NS%mat-chip-focus-state-layer-opacity, var(--%NS%mat-sys-focus-state-layer-opacity));
}
.mat-mdc-chip-selected.cdk-focused .mat-mdc-chip-focus-overlay, .mat-mdc-chip-highlighted.cdk-focused .mat-mdc-chip-focus-overlay {
  background: var(--%NS%mat-chip-selected-focus-state-layer-color, var(--%NS%mat-sys-on-secondary-container));
  opacity: var(--%NS%mat-chip-selected-focus-state-layer-opacity, var(--%NS%mat-sys-focus-state-layer-opacity));
}

.mdc-evolution-chip--%NS%disabled:not(.mdc-evolution-chip--selected) .mat-mdc-chip-avatar {
  opacity: var(--%NS%mat-chip-with-avatar-disabled-avatar-opacity, 0.38);
}

.mdc-evolution-chip--%NS%disabled:not(.mdc-evolution-chip--selected) .mat-mdc-chip-leading-icon {
  opacity: var(--%NS%mat-chip-with-icon-disabled-icon-opacity, 0.38);
}

.mdc-evolution-chip--disabled .mdc-evolution-chip__icon--trailing {
  opacity: var(--%NS%mat-chip-with-trailing-icon-disabled-trailing-icon-opacity, 0.38);
}

.mdc-evolution-chip--disabled.mdc-evolution-chip--selected .mdc-evolution-chip__checkmark {
  opacity: var(--%NS%mat-chip-with-icon-disabled-icon-opacity, 0.38);
}

.mat-mdc-standard-chip.mdc-evolution-chip--disabled {
  opacity: var(--%NS%mat-chip-disabled-container-opacity, 1);
}
.mat-mdc-standard-chip.mdc-evolution-chip--selected .mdc-evolution-chip__icon--trailing, .mat-mdc-standard-chip.mat-mdc-chip-highlighted .mdc-evolution-chip__icon--trailing {
  color: var(--%NS%mat-chip-selected-trailing-icon-color, var(--%NS%mat-sys-on-secondary-container));
}
.mat-mdc-standard-chip.mdc-evolution-chip--selected.mdc-evolution-chip--disabled .mdc-evolution-chip__icon--trailing, .mat-mdc-standard-chip.mat-mdc-chip-highlighted.mdc-evolution-chip--disabled .mdc-evolution-chip__icon--trailing {
  color: var(--%NS%mat-chip-selected-disabled-trailing-icon-color, var(--%NS%mat-sys-on-surface));
}

.mat-mdc-chip-edit, .mat-mdc-chip-remove {
  opacity: var(--%NS%mat-chip-trailing-action-opacity, 1);
}
.mat-mdc-chip-edit:focus, .mat-mdc-chip-remove:focus {
  opacity: var(--%NS%mat-chip-trailing-action-focus-opacity, 1);
}
.mat-mdc-chip-edit::after, .mat-mdc-chip-remove::after {
  background-color: var(--%NS%mat-chip-trailing-action-state-layer-color, var(--%NS%mat-sys-on-surface-variant));
}
.mat-mdc-chip-edit:hover::after, .mat-mdc-chip-remove:hover::after {
  opacity: calc(var(--%NS%mat-chip-hover-state-layer-opacity, var(--%NS%mat-sys-hover-state-layer-opacity)) + var(--%NS%mat-chip-trailing-action-hover-state-layer-opacity, var(--%NS%mat-sys-hover-state-layer-opacity)));
}
.mat-mdc-chip-edit:focus::after, .mat-mdc-chip-remove:focus::after {
  opacity: calc(var(--%NS%mat-chip-hover-state-layer-opacity, var(--%NS%mat-sys-hover-state-layer-opacity)) + var(--%NS%mat-chip-trailing-action-focus-state-layer-opacity, var(--%NS%mat-sys-focus-state-layer-opacity)));
}

.mat-mdc-chip-selected .mat-mdc-chip-remove::after,
.mat-mdc-chip-highlighted .mat-mdc-chip-remove::after {
  background-color: var(--%NS%mat-chip-selected-trailing-action-state-layer-color, var(--%NS%mat-sys-on-secondary-container));
}

.mat-mdc-chip.cdk-focused .mat-mdc-chip-edit:focus::after, .mat-mdc-chip.cdk-focused .mat-mdc-chip-remove:focus::after {
  opacity: calc(var(--%NS%mat-chip-selected-focus-state-layer-opacity, var(--%NS%mat-sys-focus-state-layer-opacity)) + var(--%NS%mat-chip-trailing-action-focus-state-layer-opacity, var(--%NS%mat-sys-focus-state-layer-opacity)));
}
.mat-mdc-chip.cdk-focused .mat-mdc-chip-edit:hover::after, .mat-mdc-chip.cdk-focused .mat-mdc-chip-remove:hover::after {
  opacity: calc(var(--%NS%mat-chip-selected-focus-state-layer-opacity, var(--%NS%mat-sys-focus-state-layer-opacity)) + var(--%NS%mat-chip-trailing-action-hover-state-layer-opacity, var(--%NS%mat-sys-hover-state-layer-opacity)));
}

.mat-mdc-standard-chip {
  -webkit-tap-highlight-color: transparent;
}
.mat-mdc-standard-chip .mat-mdc-chip-graphic,
.mat-mdc-standard-chip .mat-mdc-chip-leading-icon,
.mat-mdc-standard-chip .mat-mdc-chip-trailing-icon {
  box-sizing: content-box;
}
.mat-mdc-standard-chip._mat-animation-noopable,
.mat-mdc-standard-chip._mat-animation-noopable .mdc-evolution-chip__graphic,
.mat-mdc-standard-chip._mat-animation-noopable .mdc-evolution-chip__checkmark,
.mat-mdc-standard-chip._mat-animation-noopable .mdc-evolution-chip__checkmark-path {
  transition-duration: 1ms;
  animation-duration: 1ms;
}

.mat-mdc-chip-focus-overlay {
  top: 0;
  left: 0;
  right: 0;
  bottom: 0;
  position: absolute;
  pointer-events: none;
  opacity: 0;
  border-radius: inherit;
  transition: opacity 150ms linear;
}
._mat-animation-noopable .mat-mdc-chip-focus-overlay {
  transition: none;
}
.mat-mdc-basic-chip .mat-mdc-chip-focus-overlay {
  display: none;
}

.mat-mdc-chip .mat-ripple.mat-mdc-chip-ripple {
  top: 0;
  left: 0;
  right: 0;
  bottom: 0;
  position: absolute;
  pointer-events: none;
  border-radius: inherit;
}

.mat-mdc-chip-avatar {
  text-align: center;
  line-height: 1;
  color: var(--%NS%mat-chip-with-icon-icon-color, currentColor);
}
.mat-mdc-standard-chip .mat-mdc-chip-avatar {
  border-radius: var(--%NS%mat-chip-with-avatar-avatar-shape-radius, 24px);
}

.mat-mdc-chip {
  position: relative;
  z-index: 0;
}

.mat-mdc-chip-action-label {
  text-align: left;
  z-index: 1;
}
[dir=rtl] .mat-mdc-chip-action-label {
  text-align: right;
}
.mat-mdc-chip.mdc-evolution-chip--with-trailing-action .mat-mdc-chip-action-label {
  position: relative;
}
.mat-mdc-chip-action-label .mat-mdc-chip-primary-focus-indicator {
  position: absolute;
  top: 0;
  right: 0;
  bottom: 0;
  left: 0;
  pointer-events: none;
}
.mat-mdc-chip-action-label .mat-focus-indicator::before {
  margin: calc(calc(var(--%NS%mat-focus-indicator-border-width, 3px) + 2px) * -1);
}

.mat-mdc-chip-edit::before, .mat-mdc-chip-remove::before {
  margin: calc(var(--%NS%mat-focus-indicator-border-width, 3px) * -1);
  left: 8px;
  right: 8px;
}
.mat-mdc-chip-edit::after, .mat-mdc-chip-remove::after {
  content: "";
  display: block;
  opacity: 0;
  position: absolute;
  top: -3px;
  bottom: -3px;
  left: 5px;
  right: 5px;
  border-radius: 50%;
  box-sizing: border-box;
  padding: 12px;
  margin: -12px;
  background-clip: content-box;
}
.mat-mdc-chip-edit .mat-icon, .mat-mdc-chip-remove .mat-icon {
  width: 18px;
  height: 18px;
  font-size: 18px;
  box-sizing: content-box;
}

.mat-chip-edit-input {
  cursor: text;
  display: inline-block;
  color: inherit;
  outline: 0;
}

@media (forced-colors: active) {
  .mat-mdc-chip-selected:not(.mat-mdc-chip-multiple) {
    outline-width: 3px;
  }
}

.mat-mdc-chip-action:focus-visible .mat-focus-indicator::before {
  content: "";
}

.mdc-evolution-chip__icon, .mat-mdc-chip-edit .mat-icon, .mat-mdc-chip-remove .mat-icon {
  min-height: fit-content;
}

img.mdc-evolution-chip__icon {
  min-height: 0;
}
`],encapsulation:2})})()}return t})();var Jf=(()=>{class t extends Kf{_defaultOptions=m(Xf,{optional:!0});chipListSelectable=!0;_chipListMultiple=!1;_chipListHideSingleSelectionIndicator=this._defaultOptions?.hideSingleSelectionIndicator??!1;get selectable(){return this._selectable&&this.chipListSelectable}set selectable(e){this._selectable=e,this._changeDetectorRef.markForCheck()}_selectable=!0;get selected(){return this._selected}set selected(e){this._setSelectedState(e,!1,!0)}_selected=!1;get ariaSelected(){return this.selectable?this.selected.toString():null}basicChipAttrName="mat-basic-chip-option";selectionChange=new _e;ngOnInit(){super.ngOnInit(),this.role="presentation"}select(){this._setSelectedState(!0,!1,!0)}deselect(){this._setSelectedState(!1,!1,!0)}selectViaInteraction(){this._setSelectedState(!0,!0,!0)}toggleSelected(e=!1){return this._setSelectedState(!this.selected,e,!0),this.selected}_handlePrimaryActionInteraction(){this.disabled||(this.focus(),this.selectable&&this.toggleSelected(!0))}_hasLeadingGraphic(){return this.leadingIcon||this.avatar?!0:!this._chipListHideSingleSelectionIndicator||this._chipListMultiple}_setSelectedState(e,i,r){e!==this.selected&&(this._selected=e,r&&this.selectionChange.emit({source:this,isUserInput:i,selected:this.selected}),this._changeDetectorRef.markForCheck())}static \u0275fac=(()=>{let e;return function(r){return(e||(e=Mt(t)))(r||t)}})();static \u0275cmp=(function(){let e=["*",[["mat-chip-avatar"],["","matChipAvatar",""],["mat-chip-leading-icon"],["","matChipLeadingIcon",""]],[["mat-chip-trailing-icon"],["","matChipRemove",""],["","matChipTrailingIcon",""]]],i=["*","mat-chip-avatar, [matChipAvatar], mat-chip-leading-icon, [matChipLeadingIcon]","mat-chip-trailing-icon,[matChipRemove],[matChipTrailingIcon]"];function r(a,s){a&1&&(w(0,"span",3),re(1,1),w(2,"span",8),Js(),w(3,"svg",9),Ke(4,"path",10),C()()())}function o(a,s){a&1&&(w(0,"span",7),re(1,2),C())}return Q({type:t,selectors:[["mat-basic-chip-option"],["","mat-basic-chip-option",""],["mat-chip-option"],["","mat-chip-option",""]],hostAttrs:[1,"mat-mdc-chip","mat-mdc-chip-option"],hostVars:39,hostBindings:function(s,c){s&2&&(hn("id",c.id),we("tabindex",null)("aria-label",null)("aria-description",null)("role",c.role),ae("mdc-evolution-chip",!c._isBasicChip)("mdc-evolution-chip--filter",!c._isBasicChip)("mdc-evolution-chip--selectable",!c._isBasicChip)("mat-mdc-chip-selected",c.selected)("mat-mdc-chip-multiple",c._chipListMultiple)("mat-mdc-chip-disabled",c.disabled)("mat-mdc-chip-with-avatar",c.avatar)("mat-mdc-chip-with-leading-icon",c.leadingIcon)("mdc-evolution-chip--disabled",c.disabled)("mdc-evolution-chip--selected",c.selected)("mdc-evolution-chip--selecting",!c._animationsDisabled)("mdc-evolution-chip--with-trailing-action",c._hasTrailingIcon())("mdc-evolution-chip--with-primary-icon",c.leadingIcon||c.avatar)("mdc-evolution-chip--with-primary-graphic",c._hasLeadingGraphic())("mdc-evolution-chip--with-avatar",c.avatar)("mat-mdc-chip-highlighted",c.highlighted)("mat-mdc-chip-with-trailing-icon",c._hasTrailingIcon()))},inputs:{selectable:[2,"selectable","selectable",he],selected:[2,"selected","selected",he]},outputs:{selectionChange:"selectionChange"},features:[Qe([{provide:Kf,useExisting:t},{provide:Qf,useExisting:t}]),Ie],ngContentSelectors:i,decls:9,vars:6,consts:[[1,"mat-mdc-chip-focus-overlay"],["role","presentation",1,"mdc-evolution-chip__cell","mdc-evolution-chip__cell--primary"],["matChipAction","","role","option",3,"_allowFocusWhenDisabled"],[1,"mdc-evolution-chip__graphic","mat-mdc-chip-graphic"],[1,"mdc-evolution-chip__text-label","mat-mdc-chip-action-label"],[1,"mat-mdc-chip-primary-focus-indicator","mat-focus-indicator"],[1,"mat-mdc-chip-touch-target"],["role","presentation",1,"mdc-evolution-chip__cell","mdc-evolution-chip__cell--trailing"],[1,"mdc-evolution-chip__checkmark"],["viewBox","-2 -3 30 30","focusable","false","aria-hidden","true",1,"mdc-evolution-chip__checkmark-svg"],["fill","none","stroke","currentColor","d","M1.73,12.91 8.1,19.28 22.79,4.59",1,"mdc-evolution-chip__checkmark-path"]],template:function(s,c){s&1&&(Xe(e),Ke(0,"span",0),w(1,"span",1)(2,"button",2),le(3,r,5,0,"span",3),w(4,"span",4),re(5),Ke(6,"span",5)(7,"span",6),C()()(),le(8,o,2,0,"span",7)),s&2&&(A(2),Ye("_allowFocusWhenDisabled",!0),we("aria-description",c.ariaDescription)("aria-label",c.ariaLabel)("aria-selected",c.ariaSelected),A(),de(c._hasLeadingGraphic()?3:-1),A(5),de(c._hasTrailingIcon()?8:-1))},dependencies:[Ax],styles:[`.mdc-evolution-chip,
.mdc-evolution-chip__cell,
.mdc-evolution-chip__action {
  display: inline-flex;
  align-items: center;
}

.mdc-evolution-chip {
  position: relative;
  max-width: 100%;
}

.mat-mdc-chip-touch-target {
  position: absolute;
  top: 50%;
  left: 0;
  right: 0;
  height: 48px;
  transform: translateY(-50%);
  display: var(--%NS%mat-chip-touch-target-display, block);
  pointer-events: auto;
}

.mdc-evolution-chip__cell,
.mdc-evolution-chip__action {
  height: 100%;
}

.mdc-evolution-chip__cell--primary {
  flex-basis: 100%;
  overflow-x: hidden;
}

.mdc-evolution-chip__cell--trailing {
  flex: 1 0 auto;
}

.mdc-evolution-chip__action {
  align-items: center;
  background: none;
  border: none;
  box-sizing: content-box;
  cursor: pointer;
  display: inline-flex;
  justify-content: center;
  outline: none;
  padding: 0;
  text-decoration: none;
  color: inherit;
}

.mdc-evolution-chip__action--presentational {
  cursor: auto;
}

.mdc-evolution-chip--disabled,
.mdc-evolution-chip__action:disabled {
  pointer-events: none;
}
@media (forced-colors: active) {
  .mdc-evolution-chip--disabled,
  .mdc-evolution-chip__action:disabled {
    forced-color-adjust: none;
  }
}

.mdc-evolution-chip__action--primary {
  font: inherit;
  letter-spacing: inherit;
  white-space: inherit;
  overflow-x: hidden;
}
.mat-mdc-standard-chip .mdc-evolution-chip__action--%NS%primary::before {
  border-width: var(--%NS%mat-chip-outline-width, 1px);
  border-radius: var(--%NS%mat-chip-container-shape-radius, 8px);
  box-sizing: border-box;
  content: "";
  height: 100%;
  left: 0;
  position: absolute;
  pointer-events: none;
  top: 0;
  width: 100%;
  z-index: 1;
  border-style: solid;
}
.mat-mdc-standard-chip .mdc-evolution-chip__action--primary {
  padding-left: 12px;
  padding-right: 12px;
}
.mat-mdc-standard-chip.mdc-evolution-chip--with-primary-graphic .mdc-evolution-chip__action--primary {
  padding-left: 0;
  padding-right: 12px;
}
[dir=rtl] .mat-mdc-standard-chip.mdc-evolution-chip--with-primary-graphic .mdc-evolution-chip__action--primary {
  padding-left: 12px;
  padding-right: 0;
}
.mat-mdc-standard-chip:not(.mdc-evolution-chip--disabled) .mdc-evolution-chip__action--%NS%primary::before {
  border-color: var(--%NS%mat-chip-outline-color, var(--%NS%mat-sys-outline));
}
.mdc-evolution-chip__action--%NS%primary:not(.mdc-evolution-chip__action--presentational):not(.mdc-ripple-upgraded):focus::before {
  border-color: var(--%NS%mat-chip-focus-outline-color, var(--%NS%mat-sys-on-surface-variant));
}
.mat-mdc-standard-chip.mdc-evolution-chip--disabled .mdc-evolution-chip__action--%NS%primary::before {
  border-color: var(--%NS%mat-chip-disabled-outline-color, color-mix(in srgb, var(--%NS%mat-sys-on-surface) 12%, transparent));
}
.mat-mdc-standard-chip.mdc-evolution-chip--selected .mdc-evolution-chip__action--%NS%primary::before {
  border-width: var(--%NS%mat-chip-flat-selected-outline-width, 0);
}
.mat-mdc-basic-chip .mdc-evolution-chip__action--primary {
  font: inherit;
}
.mat-mdc-standard-chip.mdc-evolution-chip--with-leading-action .mdc-evolution-chip__action--primary {
  padding-left: 0;
  padding-right: 12px;
}
[dir=rtl] .mat-mdc-standard-chip.mdc-evolution-chip--with-leading-action .mdc-evolution-chip__action--primary {
  padding-left: 12px;
  padding-right: 0;
}
.mat-mdc-standard-chip.mdc-evolution-chip--with-trailing-action .mdc-evolution-chip__action--primary {
  padding-left: 12px;
  padding-right: 0;
}
[dir=rtl] .mat-mdc-standard-chip.mdc-evolution-chip--with-trailing-action .mdc-evolution-chip__action--primary {
  padding-left: 0;
  padding-right: 12px;
}
.mat-mdc-standard-chip.mdc-evolution-chip--with-leading-action.mdc-evolution-chip--with-trailing-action .mdc-evolution-chip__action--primary {
  padding-left: 0;
  padding-right: 0;
}
.mat-mdc-standard-chip.mdc-evolution-chip--with-primary-graphic.mdc-evolution-chip--with-trailing-action .mdc-evolution-chip__action--primary {
  padding-left: 0;
  padding-right: 0;
}
[dir=rtl] .mat-mdc-standard-chip.mdc-evolution-chip--with-primary-graphic.mdc-evolution-chip--with-trailing-action .mdc-evolution-chip__action--primary {
  padding-left: 0;
  padding-right: 0;
}
.mdc-evolution-chip--with-avatar.mdc-evolution-chip--with-primary-graphic .mdc-evolution-chip__action--primary {
  padding-left: 0;
  padding-right: 12px;
}
[dir=rtl] .mdc-evolution-chip--with-avatar.mdc-evolution-chip--with-primary-graphic .mdc-evolution-chip__action--primary {
  padding-left: 12px;
  padding-right: 0;
}
.mdc-evolution-chip--with-avatar.mdc-evolution-chip--with-primary-graphic.mdc-evolution-chip--with-trailing-action .mdc-evolution-chip__action--primary {
  padding-left: 0;
  padding-right: 0;
}
[dir=rtl] .mdc-evolution-chip--with-avatar.mdc-evolution-chip--with-primary-graphic.mdc-evolution-chip--with-trailing-action .mdc-evolution-chip__action--primary {
  padding-left: 0;
  padding-right: 0;
}

.mdc-evolution-chip__action--secondary {
  position: relative;
  overflow: visible;
}
.mat-mdc-standard-chip:not(.mdc-evolution-chip--disabled) .mdc-evolution-chip__action--secondary {
  color: var(--%NS%mat-chip-with-trailing-icon-trailing-icon-color, var(--%NS%mat-sys-on-surface-variant));
}
.mat-mdc-standard-chip.mdc-evolution-chip--disabled .mdc-evolution-chip__action--secondary {
  color: var(--%NS%mat-chip-with-trailing-icon-disabled-trailing-icon-color, var(--%NS%mat-sys-on-surface));
}
.mat-mdc-standard-chip.mdc-evolution-chip--with-trailing-action .mdc-evolution-chip__action--secondary, .mat-mdc-standard-chip.mdc-evolution-chip--with-leading-action .mdc-evolution-chip__action--secondary {
  padding-left: 8px;
  padding-right: 8px;
}
.mat-mdc-standard-chip.mdc-evolution-chip--with-primary-graphic.mdc-evolution-chip--with-trailing-action .mdc-evolution-chip__action--secondary, .mat-mdc-standard-chip.mdc-evolution-chip--with-primary-graphic.mdc-evolution-chip--with-leading-action .mdc-evolution-chip__action--secondary {
  padding-left: 8px;
  padding-right: 8px;
}
.mdc-evolution-chip--with-avatar.mdc-evolution-chip--with-primary-graphic.mdc-evolution-chip--with-trailing-action .mdc-evolution-chip__action--secondary, .mdc-evolution-chip--with-avatar.mdc-evolution-chip--with-primary-graphic.mdc-evolution-chip--with-leading-action .mdc-evolution-chip__action--secondary {
  padding-left: 8px;
  padding-right: 8px;
}
[dir=rtl] .mdc-evolution-chip--with-avatar.mdc-evolution-chip--with-primary-graphic.mdc-evolution-chip--with-trailing-action .mdc-evolution-chip__action--secondary, [dir=rtl] .mdc-evolution-chip--with-avatar.mdc-evolution-chip--with-primary-graphic.mdc-evolution-chip--with-leading-action .mdc-evolution-chip__action--secondary {
  padding-left: 8px;
  padding-right: 8px;
}

.mdc-evolution-chip__text-label {
  -webkit-user-select: none;
  user-select: none;
  white-space: nowrap;
  text-overflow: ellipsis;
  overflow: hidden;
}
.mat-mdc-standard-chip .mdc-evolution-chip__text-label {
  font-family: var(--%NS%mat-chip-label-text-font, var(--%NS%mat-sys-label-large-font));
  line-height: var(--%NS%mat-chip-label-text-line-height, var(--%NS%mat-sys-label-large-line-height));
  font-size: var(--%NS%mat-chip-label-text-size, var(--%NS%mat-sys-label-large-size));
  font-weight: var(--%NS%mat-chip-label-text-weight, var(--%NS%mat-sys-label-large-weight));
  letter-spacing: var(--%NS%mat-chip-label-text-tracking, var(--%NS%mat-sys-label-large-tracking));
}
.mat-mdc-standard-chip:not(.mdc-evolution-chip--disabled) .mdc-evolution-chip__text-label {
  color: var(--%NS%mat-chip-label-text-color, var(--%NS%mat-sys-on-surface-variant));
}
.mat-mdc-standard-chip.mdc-evolution-chip--%NS%selected:not(.mdc-evolution-chip--disabled) .mdc-evolution-chip__text-label {
  color: var(--%NS%mat-chip-selected-label-text-color, var(--%NS%mat-sys-on-secondary-container));
}
.mat-mdc-standard-chip.mdc-evolution-chip--disabled .mdc-evolution-chip__text-label, .mat-mdc-standard-chip.mdc-evolution-chip--selected.mdc-evolution-chip--disabled .mdc-evolution-chip__text-label {
  color: var(--%NS%mat-chip-disabled-label-text-color, color-mix(in srgb, var(--%NS%mat-sys-on-surface) 38%, transparent));
}

.mdc-evolution-chip__graphic {
  align-items: center;
  display: inline-flex;
  justify-content: center;
  overflow: hidden;
  pointer-events: none;
  position: relative;
  flex: 1 0 auto;
}
.mat-mdc-standard-chip .mdc-evolution-chip__graphic {
  width: var(--%NS%mat-chip-with-avatar-avatar-size, 24px);
  height: var(--%NS%mat-chip-with-avatar-avatar-size, 24px);
  font-size: var(--%NS%mat-chip-with-avatar-avatar-size, 24px);
}
.mdc-evolution-chip--selecting .mdc-evolution-chip__graphic {
  transition: width 150ms 0ms cubic-bezier(0.4, 0, 0.2, 1);
}
.mdc-evolution-chip--%NS%selectable:not(.mdc-evolution-chip--selected):not(.mdc-evolution-chip--with-primary-icon) .mdc-evolution-chip__graphic {
  width: 0;
}
.mat-mdc-standard-chip.mdc-evolution-chip--with-primary-graphic .mdc-evolution-chip__graphic {
  padding-left: 6px;
  padding-right: 6px;
}
.mdc-evolution-chip--with-avatar.mdc-evolution-chip--with-primary-graphic .mdc-evolution-chip__graphic {
  padding-left: 4px;
  padding-right: 8px;
}
[dir=rtl] .mdc-evolution-chip--with-avatar.mdc-evolution-chip--with-primary-graphic .mdc-evolution-chip__graphic {
  padding-left: 8px;
  padding-right: 4px;
}
.mat-mdc-standard-chip.mdc-evolution-chip--with-primary-graphic.mdc-evolution-chip--with-trailing-action .mdc-evolution-chip__graphic {
  padding-left: 6px;
  padding-right: 6px;
}
.mdc-evolution-chip--with-avatar.mdc-evolution-chip--with-primary-graphic.mdc-evolution-chip--with-trailing-action .mdc-evolution-chip__graphic {
  padding-left: 4px;
  padding-right: 8px;
}
[dir=rtl] .mdc-evolution-chip--with-avatar.mdc-evolution-chip--with-primary-graphic.mdc-evolution-chip--with-trailing-action .mdc-evolution-chip__graphic {
  padding-left: 8px;
  padding-right: 4px;
}
.mdc-evolution-chip--with-avatar.mdc-evolution-chip--with-primary-graphic.mdc-evolution-chip--with-leading-action .mdc-evolution-chip__graphic {
  padding-left: 0;
}

.mdc-evolution-chip__checkmark {
  position: absolute;
  opacity: 0;
  top: 50%;
  left: 50%;
  height: 20px;
  width: 20px;
}
.mat-mdc-standard-chip:not(.mdc-evolution-chip--disabled) .mdc-evolution-chip__checkmark {
  color: var(--%NS%mat-chip-with-icon-selected-icon-color, var(--%NS%mat-sys-on-secondary-container));
}
.mat-mdc-standard-chip.mdc-evolution-chip--disabled .mdc-evolution-chip__checkmark {
  color: var(--%NS%mat-chip-with-icon-disabled-icon-color, var(--%NS%mat-sys-on-surface));
}
.mdc-evolution-chip--selecting .mdc-evolution-chip__checkmark {
  transition: transform 150ms 0ms cubic-bezier(0.4, 0, 0.2, 1);
  transform: translate(-75%, -50%);
}
.mdc-evolution-chip--selected .mdc-evolution-chip__checkmark {
  transform: translate(-50%, -50%);
  opacity: 1;
}

.mdc-evolution-chip__checkmark-svg {
  display: block;
}

.mdc-evolution-chip__checkmark-path {
  stroke-width: 2px;
  stroke-dasharray: 29.7833385;
  stroke-dashoffset: 29.7833385;
  stroke: currentColor;
}
.mdc-evolution-chip--selecting .mdc-evolution-chip__checkmark-path {
  transition: stroke-dashoffset 150ms 45ms cubic-bezier(0.4, 0, 0.2, 1);
}
.mdc-evolution-chip--selected .mdc-evolution-chip__checkmark-path {
  stroke-dashoffset: 0;
}
@media (forced-colors: active) {
  .mdc-evolution-chip__checkmark-path {
    stroke: CanvasText !important;
  }
}

.mat-mdc-standard-chip .mdc-evolution-chip__icon--trailing {
  height: 18px;
  width: 18px;
  font-size: 18px;
}
.mdc-evolution-chip--disabled .mdc-evolution-chip__icon--trailing.mat-mdc-chip-remove {
  opacity: calc(var(--%NS%mat-chip-trailing-action-opacity, 1) * var(--%NS%mat-chip-with-trailing-icon-disabled-trailing-icon-opacity, 0.38));
}
.mdc-evolution-chip--disabled .mdc-evolution-chip__icon--trailing.mat-mdc-chip-remove:focus {
  opacity: calc(var(--%NS%mat-chip-trailing-action-focus-opacity, 1) * var(--%NS%mat-chip-with-trailing-icon-disabled-trailing-icon-opacity, 0.38));
}

.mat-mdc-standard-chip {
  border-radius: var(--%NS%mat-chip-container-shape-radius, 8px);
  height: var(--%NS%mat-chip-container-height, 32px);
}
.mat-mdc-standard-chip:not(.mdc-evolution-chip--disabled) {
  background-color: var(--%NS%mat-chip-elevated-container-color, transparent);
}
.mat-mdc-standard-chip.mdc-evolution-chip--disabled {
  background-color: var(--%NS%mat-chip-elevated-disabled-container-color);
}
.mat-mdc-standard-chip.mdc-evolution-chip--%NS%selected:not(.mdc-evolution-chip--disabled) {
  background-color: var(--%NS%mat-chip-elevated-selected-container-color, var(--%NS%mat-sys-secondary-container));
}
.mat-mdc-standard-chip.mdc-evolution-chip--selected.mdc-evolution-chip--disabled {
  background-color: var(--%NS%mat-chip-flat-disabled-selected-container-color, color-mix(in srgb, var(--%NS%mat-sys-on-surface) 12%, transparent));
}
@media (forced-colors: active) {
  .mat-mdc-standard-chip {
    outline: solid 1px;
  }
}

.mat-mdc-standard-chip .mdc-evolution-chip__icon--primary {
  width: var(--%NS%mat-chip-with-icon-icon-size, 18px);
  height: var(--%NS%mat-chip-with-icon-icon-size, 18px);
  font-size: var(--%NS%mat-chip-with-icon-icon-size, 18px);
}
.mdc-evolution-chip--selected .mdc-evolution-chip__icon--primary {
  opacity: 0;
}
.mat-mdc-standard-chip:not(.mdc-evolution-chip--disabled) .mdc-evolution-chip__icon--primary {
  color: var(--%NS%mat-chip-with-icon-icon-color, var(--%NS%mat-sys-on-surface-variant));
}
.mat-mdc-standard-chip.mdc-evolution-chip--disabled .mdc-evolution-chip__icon--primary {
  color: var(--%NS%mat-chip-with-icon-disabled-icon-color, var(--%NS%mat-sys-on-surface));
}

.mat-mdc-chip-highlighted {
  --%NS%mat-chip-with-icon-icon-color: var(--%NS%mat-chip-with-icon-selected-icon-color, var(--%NS%mat-sys-on-secondary-container));
  --%NS%mat-chip-elevated-container-color: var(--%NS%mat-chip-elevated-selected-container-color, var(--%NS%mat-sys-secondary-container));
  --%NS%mat-chip-label-text-color: var(--%NS%mat-chip-selected-label-text-color, var(--%NS%mat-sys-on-secondary-container));
  --%NS%mat-chip-outline-width: var(--%NS%mat-chip-flat-selected-outline-width, 0);
}

.mat-mdc-chip-focus-overlay {
  background: var(--%NS%mat-chip-focus-state-layer-color, var(--%NS%mat-sys-on-surface-variant));
}
.mat-mdc-chip-selected .mat-mdc-chip-focus-overlay, .mat-mdc-chip-highlighted .mat-mdc-chip-focus-overlay {
  background: var(--%NS%mat-chip-selected-focus-state-layer-color, var(--%NS%mat-sys-on-secondary-container));
}
.mat-mdc-chip:hover .mat-mdc-chip-focus-overlay {
  background: var(--%NS%mat-chip-hover-state-layer-color, var(--%NS%mat-sys-on-surface-variant));
  opacity: var(--%NS%mat-chip-hover-state-layer-opacity, var(--%NS%mat-sys-hover-state-layer-opacity));
}
.mat-mdc-chip-focus-overlay .mat-mdc-chip-selected:hover, .mat-mdc-chip-highlighted:hover .mat-mdc-chip-focus-overlay {
  background: var(--%NS%mat-chip-selected-hover-state-layer-color, var(--%NS%mat-sys-on-secondary-container));
  opacity: var(--%NS%mat-chip-selected-hover-state-layer-opacity, var(--%NS%mat-sys-hover-state-layer-opacity));
}
.mat-mdc-chip.cdk-focused .mat-mdc-chip-focus-overlay {
  background: var(--%NS%mat-chip-focus-state-layer-color, var(--%NS%mat-sys-on-surface-variant));
  opacity: var(--%NS%mat-chip-focus-state-layer-opacity, var(--%NS%mat-sys-focus-state-layer-opacity));
}
.mat-mdc-chip-selected.cdk-focused .mat-mdc-chip-focus-overlay, .mat-mdc-chip-highlighted.cdk-focused .mat-mdc-chip-focus-overlay {
  background: var(--%NS%mat-chip-selected-focus-state-layer-color, var(--%NS%mat-sys-on-secondary-container));
  opacity: var(--%NS%mat-chip-selected-focus-state-layer-opacity, var(--%NS%mat-sys-focus-state-layer-opacity));
}

.mdc-evolution-chip--%NS%disabled:not(.mdc-evolution-chip--selected) .mat-mdc-chip-avatar {
  opacity: var(--%NS%mat-chip-with-avatar-disabled-avatar-opacity, 0.38);
}

.mdc-evolution-chip--%NS%disabled:not(.mdc-evolution-chip--selected) .mat-mdc-chip-leading-icon {
  opacity: var(--%NS%mat-chip-with-icon-disabled-icon-opacity, 0.38);
}

.mdc-evolution-chip--disabled .mdc-evolution-chip__icon--trailing {
  opacity: var(--%NS%mat-chip-with-trailing-icon-disabled-trailing-icon-opacity, 0.38);
}

.mdc-evolution-chip--disabled.mdc-evolution-chip--selected .mdc-evolution-chip__checkmark {
  opacity: var(--%NS%mat-chip-with-icon-disabled-icon-opacity, 0.38);
}

.mat-mdc-standard-chip.mdc-evolution-chip--disabled {
  opacity: var(--%NS%mat-chip-disabled-container-opacity, 1);
}
.mat-mdc-standard-chip.mdc-evolution-chip--selected .mdc-evolution-chip__icon--trailing, .mat-mdc-standard-chip.mat-mdc-chip-highlighted .mdc-evolution-chip__icon--trailing {
  color: var(--%NS%mat-chip-selected-trailing-icon-color, var(--%NS%mat-sys-on-secondary-container));
}
.mat-mdc-standard-chip.mdc-evolution-chip--selected.mdc-evolution-chip--disabled .mdc-evolution-chip__icon--trailing, .mat-mdc-standard-chip.mat-mdc-chip-highlighted.mdc-evolution-chip--disabled .mdc-evolution-chip__icon--trailing {
  color: var(--%NS%mat-chip-selected-disabled-trailing-icon-color, var(--%NS%mat-sys-on-surface));
}

.mat-mdc-chip-edit, .mat-mdc-chip-remove {
  opacity: var(--%NS%mat-chip-trailing-action-opacity, 1);
}
.mat-mdc-chip-edit:focus, .mat-mdc-chip-remove:focus {
  opacity: var(--%NS%mat-chip-trailing-action-focus-opacity, 1);
}
.mat-mdc-chip-edit::after, .mat-mdc-chip-remove::after {
  background-color: var(--%NS%mat-chip-trailing-action-state-layer-color, var(--%NS%mat-sys-on-surface-variant));
}
.mat-mdc-chip-edit:hover::after, .mat-mdc-chip-remove:hover::after {
  opacity: calc(var(--%NS%mat-chip-hover-state-layer-opacity, var(--%NS%mat-sys-hover-state-layer-opacity)) + var(--%NS%mat-chip-trailing-action-hover-state-layer-opacity, var(--%NS%mat-sys-hover-state-layer-opacity)));
}
.mat-mdc-chip-edit:focus::after, .mat-mdc-chip-remove:focus::after {
  opacity: calc(var(--%NS%mat-chip-hover-state-layer-opacity, var(--%NS%mat-sys-hover-state-layer-opacity)) + var(--%NS%mat-chip-trailing-action-focus-state-layer-opacity, var(--%NS%mat-sys-focus-state-layer-opacity)));
}

.mat-mdc-chip-selected .mat-mdc-chip-remove::after,
.mat-mdc-chip-highlighted .mat-mdc-chip-remove::after {
  background-color: var(--%NS%mat-chip-selected-trailing-action-state-layer-color, var(--%NS%mat-sys-on-secondary-container));
}

.mat-mdc-chip.cdk-focused .mat-mdc-chip-edit:focus::after, .mat-mdc-chip.cdk-focused .mat-mdc-chip-remove:focus::after {
  opacity: calc(var(--%NS%mat-chip-selected-focus-state-layer-opacity, var(--%NS%mat-sys-focus-state-layer-opacity)) + var(--%NS%mat-chip-trailing-action-focus-state-layer-opacity, var(--%NS%mat-sys-focus-state-layer-opacity)));
}
.mat-mdc-chip.cdk-focused .mat-mdc-chip-edit:hover::after, .mat-mdc-chip.cdk-focused .mat-mdc-chip-remove:hover::after {
  opacity: calc(var(--%NS%mat-chip-selected-focus-state-layer-opacity, var(--%NS%mat-sys-focus-state-layer-opacity)) + var(--%NS%mat-chip-trailing-action-hover-state-layer-opacity, var(--%NS%mat-sys-hover-state-layer-opacity)));
}

.mat-mdc-standard-chip {
  -webkit-tap-highlight-color: transparent;
}
.mat-mdc-standard-chip .mat-mdc-chip-graphic,
.mat-mdc-standard-chip .mat-mdc-chip-leading-icon,
.mat-mdc-standard-chip .mat-mdc-chip-trailing-icon {
  box-sizing: content-box;
}
.mat-mdc-standard-chip._mat-animation-noopable,
.mat-mdc-standard-chip._mat-animation-noopable .mdc-evolution-chip__graphic,
.mat-mdc-standard-chip._mat-animation-noopable .mdc-evolution-chip__checkmark,
.mat-mdc-standard-chip._mat-animation-noopable .mdc-evolution-chip__checkmark-path {
  transition-duration: 1ms;
  animation-duration: 1ms;
}

.mat-mdc-chip-focus-overlay {
  top: 0;
  left: 0;
  right: 0;
  bottom: 0;
  position: absolute;
  pointer-events: none;
  opacity: 0;
  border-radius: inherit;
  transition: opacity 150ms linear;
}
._mat-animation-noopable .mat-mdc-chip-focus-overlay {
  transition: none;
}
.mat-mdc-basic-chip .mat-mdc-chip-focus-overlay {
  display: none;
}

.mat-mdc-chip .mat-ripple.mat-mdc-chip-ripple {
  top: 0;
  left: 0;
  right: 0;
  bottom: 0;
  position: absolute;
  pointer-events: none;
  border-radius: inherit;
}

.mat-mdc-chip-avatar {
  text-align: center;
  line-height: 1;
  color: var(--%NS%mat-chip-with-icon-icon-color, currentColor);
}
.mat-mdc-standard-chip .mat-mdc-chip-avatar {
  border-radius: var(--%NS%mat-chip-with-avatar-avatar-shape-radius, 24px);
}

.mat-mdc-chip {
  position: relative;
  z-index: 0;
}

.mat-mdc-chip-action-label {
  text-align: left;
  z-index: 1;
}
[dir=rtl] .mat-mdc-chip-action-label {
  text-align: right;
}
.mat-mdc-chip.mdc-evolution-chip--with-trailing-action .mat-mdc-chip-action-label {
  position: relative;
}
.mat-mdc-chip-action-label .mat-mdc-chip-primary-focus-indicator {
  position: absolute;
  top: 0;
  right: 0;
  bottom: 0;
  left: 0;
  pointer-events: none;
}
.mat-mdc-chip-action-label .mat-focus-indicator::before {
  margin: calc(calc(var(--%NS%mat-focus-indicator-border-width, 3px) + 2px) * -1);
}

.mat-mdc-chip-edit::before, .mat-mdc-chip-remove::before {
  margin: calc(var(--%NS%mat-focus-indicator-border-width, 3px) * -1);
  left: 8px;
  right: 8px;
}
.mat-mdc-chip-edit::after, .mat-mdc-chip-remove::after {
  content: "";
  display: block;
  opacity: 0;
  position: absolute;
  top: -3px;
  bottom: -3px;
  left: 5px;
  right: 5px;
  border-radius: 50%;
  box-sizing: border-box;
  padding: 12px;
  margin: -12px;
  background-clip: content-box;
}
.mat-mdc-chip-edit .mat-icon, .mat-mdc-chip-remove .mat-icon {
  width: 18px;
  height: 18px;
  font-size: 18px;
  box-sizing: content-box;
}

.mat-chip-edit-input {
  cursor: text;
  display: inline-block;
  color: inherit;
  outline: 0;
}

@media (forced-colors: active) {
  .mat-mdc-chip-selected:not(.mat-mdc-chip-multiple) {
    outline-width: 3px;
  }
}

.mat-mdc-chip-action:focus-visible .mat-focus-indicator::before {
  content: "";
}

.mdc-evolution-chip__icon, .mat-mdc-chip-edit .mat-icon, .mat-mdc-chip-remove .mat-icon {
  min-height: fit-content;
}

img.mdc-evolution-chip__icon {
  min-height: 0;
}
`],encapsulation:2})})()}return t})();var pR=(()=>{class t{_elementRef=m(H);_changeDetectorRef=m(yt);_dir=m(Pn,{optional:!0});_lastDestroyedFocusedChipIndex=null;_keyManager;_destroyed=new x;_defaultRole="presentation";get chipFocusChanges(){return this._getChipStream(e=>e._onFocus)}get chipDestroyedChanges(){return this._getChipStream(e=>e.destroyed)}get chipRemovedChanges(){return this._getChipStream(e=>e.removed)}get disabled(){return this._disabled}set disabled(e){this._disabled=e,this._syncChipsState()}_disabled=!1;get empty(){return!this._chips||this._chips.length===0}get role(){return this._explicitRole?this._explicitRole:this.empty?null:this._defaultRole}tabIndex=0;set role(e){this._explicitRole=e}_explicitRole=null;get focused(){return this._hasFocusedChip()}_chips;_chipActions=new Nn;ngAfterViewInit(){this._setUpFocusManagement(),this._trackChipSetChanges(),this._trackDestroyedFocusedChip()}ngOnDestroy(){this._keyManager?.destroy(),this._chipActions.destroy(),this._destroyed.next(),this._destroyed.complete()}_hasFocusedChip(){return this._chips&&this._chips.some(e=>e._hasFocus())}_syncChipsState(){this._chips?.forEach(e=>{e._chipListDisabled=this._disabled,e._changeDetectorRef.markForCheck()})}focus(){}_handleKeydown(e){this._originatesFromChip(e)&&this._keyManager.onKeydown(e)}_isValidIndex(e){return e>=0&&e<this._chips.length}_allowFocusEscape(){let e=this._elementRef.nativeElement.tabIndex;e!==-1&&(this._elementRef.nativeElement.tabIndex=-1,setTimeout(()=>this._elementRef.nativeElement.tabIndex=e))}_getChipStream(e){return this._chips.changes.pipe(Yt(null),yo(()=>sr(...this._chips.map(e))))}_originatesFromChip(e){let i=e.target;for(;i&&i!==this._elementRef.nativeElement;){if(i.classList.contains("mat-mdc-chip"))return!0;i=i.parentElement}return!1}_setUpFocusManagement(){this._chips.changes.pipe(Yt(this._chips)).subscribe(e=>{let i=[];e.forEach(r=>r._getActions().forEach(o=>i.push(o))),this._chipActions.reset(i),this._chipActions.notifyOnChanges()}),this._keyManager=new ba(this._chipActions).withVerticalOrientation().withHorizontalOrientation(this._dir?this._dir.value:"ltr").withHomeAndEnd().skipPredicate(e=>this._skipPredicate(e)),this.chipFocusChanges.pipe(ve(this._destroyed)).subscribe(({chip:e})=>{let i=e._getSourceAction(document.activeElement);i&&this._keyManager.updateActiveItem(i)}),this._dir?.change.pipe(ve(this._destroyed)).subscribe(e=>this._keyManager.withHorizontalOrientation(e))}_skipPredicate(e){return e.disabled}_trackChipSetChanges(){this._chips.changes.pipe(Yt(null),ve(this._destroyed)).subscribe(()=>{this.disabled&&Promise.resolve().then(()=>this._syncChipsState()),this._redirectDestroyedChipFocus()})}_trackDestroyedFocusedChip(){this.chipDestroyedChanges.pipe(ve(this._destroyed)).subscribe(e=>{let r=this._chips.toArray().indexOf(e.chip),o=e.chip._hasFocus(),a=e.chip._hadFocusOnRemove&&this._keyManager.activeItem&&e.chip._getActions().includes(this._keyManager.activeItem),s=o||a;this._isValidIndex(r)&&s&&(this._lastDestroyedFocusedChipIndex=r)})}_redirectDestroyedChipFocus(){if(this._lastDestroyedFocusedChipIndex!=null){if(this._chips.length){let e=Math.min(this._lastDestroyedFocusedChipIndex,this._chips.length-1),i=this._chips.toArray()[e];i.disabled?this._chips.length===1?this.focus():this._keyManager.setPreviousItemActive():i.focus()}else this.focus();this._lastDestroyedFocusedChipIndex=null}}static \u0275fac=function(i){return new(i||t)};static \u0275cmp=(function(){return Q({type:t,selectors:[["mat-chip-set"]],contentQueries:function(r,o,a){if(r&1&&ni(a,Kf,5),r&2){let s;J(s=ee())&&(o._chips=s)}},hostAttrs:[1,"mat-mdc-chip-set","mdc-evolution-chip-set"],hostVars:1,hostBindings:function(r,o){r&1&&me("keydown",function(s){return o._handleKeydown(s)}),r&2&&we("role",o.role)},inputs:{disabled:[2,"disabled","disabled",he],role:"role",tabIndex:[2,"tabIndex","tabIndex",i=>i==null?0:ra(i)]},ngContentSelectors:["*"],decls:2,vars:0,consts:[["role","presentation",1,"mdc-evolution-chip-set__chips"]],template:function(r,o){r&1&&(Xe(),Ze(0,"div",0),re(1),nt())},styles:[`.mat-mdc-chip-set {
  display: flex;
}
.mat-mdc-chip-set:focus {
  outline: none;
}
.mat-mdc-chip-set .mdc-evolution-chip-set__chips {
  min-width: 100%;
  margin-left: -8px;
  margin-right: 0;
}
.mat-mdc-chip-set .mdc-evolution-chip {
  margin: 8px 0 8px 8px;
}
[dir=rtl] .mat-mdc-chip-set .mdc-evolution-chip-set__chips {
  margin-left: 0;
  margin-right: -8px;
}
[dir=rtl] .mat-mdc-chip-set .mdc-evolution-chip {
  margin-left: 0;
  margin-right: 8px;
}

.mdc-evolution-chip-set__chips {
  display: flex;
  flex-flow: wrap;
  min-width: 0;
}

.mat-mdc-chip-set-stacked {
  flex-direction: column;
  align-items: flex-start;
}
.mat-mdc-chip-set-stacked .mat-mdc-chip {
  width: 100%;
}
.mat-mdc-chip-set-stacked .mdc-evolution-chip__graphic {
  flex-grow: 0;
}
.mat-mdc-chip-set-stacked .mdc-evolution-chip__action--primary {
  flex-basis: 100%;
  justify-content: start;
}

input.mat-mdc-chip-input {
  flex: 1 0 150px;
  margin-left: 8px;
}
[dir=rtl] input.mat-mdc-chip-input {
  margin-left: 0;
  margin-right: 8px;
}
.mat-mdc-form-field:not(.mat-form-field-hide-placeholder) input.mat-mdc-chip-input::placeholder {
  opacity: 1;
}
.mat-mdc-form-field:not(.mat-form-field-hide-placeholder) input.mat-mdc-chip-input::-moz-placeholder {
  opacity: 1;
}
.mat-mdc-form-field:not(.mat-form-field-hide-placeholder) input.mat-mdc-chip-input::-webkit-input-placeholder {
  opacity: 1;
}
.mat-mdc-form-field:not(.mat-form-field-hide-placeholder) input.mat-mdc-chip-input:-ms-input-placeholder {
  opacity: 1;
}
.mat-mdc-chip-set + input.mat-mdc-chip-input {
  margin-left: 0;
  margin-right: 0;
}
`],encapsulation:2})})()}return t})(),Zf=class{source;value;constructor(n,e){this.source=n,this.value=e}},fR={provide:Pf,useExisting:Et(()=>eh),multi:!0},eh=(()=>{class t extends pR{_onTouched=()=>{};_onChange=()=>{};_defaultRole="listbox";_defaultOptions=m(Xf,{optional:!0});get multiple(){return this._multiple}set multiple(e){this._multiple=e,this._syncListboxProperties()}_multiple=!1;get selected(){let e=this._chips.toArray().filter(i=>i.selected);return this.multiple?e:e[0]}ariaOrientation="horizontal";get selectable(){return this._selectable}set selectable(e){this._selectable=e,this._syncListboxProperties()}_selectable=!0;compareWith=(e,i)=>e===i;required=!1;get hideSingleSelectionIndicator(){return this._hideSingleSelectionIndicator}set hideSingleSelectionIndicator(e){this._hideSingleSelectionIndicator=e,this._syncListboxProperties()}_hideSingleSelectionIndicator=this._defaultOptions?.hideSingleSelectionIndicator??!1;get chipSelectionChanges(){return this._getChipStream(e=>e.selectionChange)}get chipBlurChanges(){return this._getChipStream(e=>e._onBlur)}get value(){return this._value}set value(e){this._chips&&this._chips.length&&this._setSelectionByValue(e,!1),this._value=e}_value;change=new _e;_chips=void 0;ngAfterContentInit(){this._chips.changes.pipe(Yt(null),ve(this._destroyed)).subscribe(()=>{this.value!==void 0&&Promise.resolve().then(()=>{this._setSelectionByValue(this.value,!1)}),this._syncListboxProperties()}),this.chipBlurChanges.pipe(ve(this._destroyed)).subscribe(()=>this._blur()),this.chipSelectionChanges.pipe(ve(this._destroyed)).subscribe(e=>{this.multiple||this._chips.forEach(i=>{i!==e.source&&i._setSelectedState(!1,!1,!1)}),e.isUserInput&&this._propagateChanges()})}focus(){if(this.disabled)return;let e=this._getFirstSelectedChip();e&&!e.disabled?e.focus():this._chips.length>0?this._keyManager.setFirstItemActive():this._elementRef.nativeElement.focus()}writeValue(e){e!=null?this.value=e:this.value=void 0}registerOnChange(e){this._onChange=e}registerOnTouched(e){this._onTouched=e}setDisabledState(e){this.disabled=e}_setSelectionByValue(e,i=!0){this._clearSelection(),Array.isArray(e)?e.forEach(r=>this._selectValue(r,i)):this._selectValue(e,i)}_blur(){this.disabled||setTimeout(()=>{this.focused||this._markAsTouched()})}_keydown(e){e.keyCode===9&&super._allowFocusEscape()}_markAsTouched(){this._onTouched(),this._changeDetectorRef.markForCheck()}_propagateChanges(){let e=null;Array.isArray(this.selected)?e=this.selected.map(i=>i.value):e=this.selected?this.selected.value:void 0,this._value=e,this.change.emit(new Zf(this,e)),this._onChange(e),this._changeDetectorRef.markForCheck()}_clearSelection(e){this._chips.forEach(i=>{i!==e&&i.deselect()})}_selectValue(e,i){let r=this._chips.find(o=>o.value!=null&&this.compareWith(o.value,e));return r&&(i?r.selectViaInteraction():r.select()),r}_syncListboxProperties(){this._chips&&Promise.resolve().then(()=>{this._chips.forEach(e=>{e._chipListMultiple=this.multiple,e.chipListSelectable=this._selectable,e._chipListHideSingleSelectionIndicator=this.hideSingleSelectionIndicator,e._changeDetectorRef.markForCheck()})})}_getFirstSelectedChip(){return Array.isArray(this.selected)?this.selected.length?this.selected[0]:void 0:this.selected}_skipPredicate(e){return!1}static \u0275fac=(()=>{let e;return function(r){return(e||(e=Mt(t)))(r||t)}})();static \u0275cmp=(function(){let e=["*"];return Q({type:t,selectors:[["mat-chip-listbox"]],contentQueries:function(r,o,a){if(r&1&&ni(a,Jf,5),r&2){let s;J(s=ee())&&(o._chips=s)}},hostAttrs:[1,"mdc-evolution-chip-set","mat-mdc-chip-listbox"],hostVars:10,hostBindings:function(r,o){r&1&&me("focus",function(){return o.focus()})("blur",function(){return o._blur()})("keydown",function(s){return o._keydown(s)}),r&2&&(hn("tabIndex",o.disabled||o.empty?-1:o.tabIndex),we("role",o.role)("aria-required",o.role?o.required:null)("aria-disabled",o.disabled.toString())("aria-multiselectable",o.multiple)("aria-orientation",o.ariaOrientation),ae("mat-mdc-chip-list-disabled",o.disabled)("mat-mdc-chip-list-required",o.required))},inputs:{multiple:[2,"multiple","multiple",he],ariaOrientation:[0,"aria-orientation","ariaOrientation"],selectable:[2,"selectable","selectable",he],compareWith:"compareWith",required:[2,"required","required",he],hideSingleSelectionIndicator:[2,"hideSingleSelectionIndicator","hideSingleSelectionIndicator",he],value:"value"},outputs:{change:"change"},features:[Qe([fR]),Ie],ngContentSelectors:e,decls:2,vars:0,consts:[["role","presentation",1,"mdc-evolution-chip-set__chips"]],template:function(r,o){r&1&&(Xe(),Ze(0,"div",0),re(1),nt())},styles:[`.mat-mdc-chip-set {
  display: flex;
}
.mat-mdc-chip-set:focus {
  outline: none;
}
.mat-mdc-chip-set .mdc-evolution-chip-set__chips {
  min-width: 100%;
  margin-left: -8px;
  margin-right: 0;
}
.mat-mdc-chip-set .mdc-evolution-chip {
  margin: 8px 0 8px 8px;
}
[dir=rtl] .mat-mdc-chip-set .mdc-evolution-chip-set__chips {
  margin-left: 0;
  margin-right: -8px;
}
[dir=rtl] .mat-mdc-chip-set .mdc-evolution-chip {
  margin-left: 0;
  margin-right: 8px;
}

.mdc-evolution-chip-set__chips {
  display: flex;
  flex-flow: wrap;
  min-width: 0;
}

.mat-mdc-chip-set-stacked {
  flex-direction: column;
  align-items: flex-start;
}
.mat-mdc-chip-set-stacked .mat-mdc-chip {
  width: 100%;
}
.mat-mdc-chip-set-stacked .mdc-evolution-chip__graphic {
  flex-grow: 0;
}
.mat-mdc-chip-set-stacked .mdc-evolution-chip__action--primary {
  flex-basis: 100%;
  justify-content: start;
}

input.mat-mdc-chip-input {
  flex: 1 0 150px;
  margin-left: 8px;
}
[dir=rtl] input.mat-mdc-chip-input {
  margin-left: 0;
  margin-right: 8px;
}
.mat-mdc-form-field:not(.mat-form-field-hide-placeholder) input.mat-mdc-chip-input::placeholder {
  opacity: 1;
}
.mat-mdc-form-field:not(.mat-form-field-hide-placeholder) input.mat-mdc-chip-input::-moz-placeholder {
  opacity: 1;
}
.mat-mdc-form-field:not(.mat-form-field-hide-placeholder) input.mat-mdc-chip-input::-webkit-input-placeholder {
  opacity: 1;
}
.mat-mdc-form-field:not(.mat-form-field-hide-placeholder) input.mat-mdc-chip-input:-ms-input-placeholder {
  opacity: 1;
}
.mat-mdc-chip-set + input.mat-mdc-chip-input {
  margin-left: 0;
  margin-right: 0;
}
`],encapsulation:2})})()}return t})();var kx=(()=>{class t{static \u0275fac=function(i){return new(i||t)};static \u0275mod=X({type:t});static \u0275inj=K({providers:[Kl,{provide:Xf,useValue:{separatorKeyCodes:[13]}}],imports:[Rl,Re]})}return t})();var ka=(()=>{class t{static \u0275fac=function(i){return new(i||t)};static \u0275mod=X({type:t});static \u0275inj=K({imports:[xl,Ql,Re]})}return t})();function Rx(t){return Error(`Unable to find icon with the name "${t}"`)}function vR(){return Error("Could not find HttpClient for use with Angular Material icons. Please add provideHttpClient() to your providers.")}function Ox(t){return Error(`The URL provided to MatIconRegistry was not trusted as a resource URL via Angular's DomSanitizer. Attempted URL was "${t}".`)}function Fx(t){return Error(`The literal provided to MatIconRegistry was not trusted as safe HTML by Angular's DomSanitizer. Attempted literal was "${t}".`)}var Ln=class{url;svgText;options;svgElement=null;constructor(n,e,i){this.url=n,this.svgText=e,this.options=i}},ed=(()=>{class t{_httpClient;_sanitizer;_errorHandler;_document;_svgIconConfigs=new Map;_iconSetConfigs=new Map;_cachedIconsByUrl=new Map;_inProgressUrlFetches=new Map;_fontCssClassesByAlias=new Map;_resolvers=[];_defaultFontSetClass;constructor(e,i,r,o){this._httpClient=e,this._sanitizer=i,this._errorHandler=o,this._document=r}addSvgIcon(e,i,r){return this.addSvgIconInNamespace("",e,i,r)}addSvgIconLiteral(e,i,r){return this.addSvgIconLiteralInNamespace("",e,i,r)}addSvgIconInNamespace(e,i,r,o){return this._addSvgIconConfig(e,i,new Ln(r,null,o))}addSvgIconResolver(e){return this._resolvers.push(e),this}addSvgIconLiteralInNamespace(e,i,r,o){let a=this._sanitizer.sanitize(He.HTML,r);if(!a)throw Fx(r);let s=qi(a);return this._addSvgIconConfig(e,i,new Ln("",s,o))}addSvgIconSet(e,i){return this.addSvgIconSetInNamespace("",e,i)}addSvgIconSetLiteral(e,i){return this.addSvgIconSetLiteralInNamespace("",e,i)}addSvgIconSetInNamespace(e,i,r){return this._addSvgIconSetConfig(e,new Ln(i,null,r))}addSvgIconSetLiteralInNamespace(e,i,r){let o=this._sanitizer.sanitize(He.HTML,i);if(!o)throw Fx(i);let a=qi(o);return this._addSvgIconSetConfig(e,new Ln("",a,r))}registerFontClassAlias(e,i=e){return this._fontCssClassesByAlias.set(e,i),this}classNameForFontAlias(e){return this._fontCssClassesByAlias.get(e)||e}setDefaultFontSetClass(...e){return this._defaultFontSetClass=e,this}getDefaultFontSetClass(){return this._defaultFontSetClass??=bR(this._document),this._defaultFontSetClass}getSvgIconFromUrl(e){let i=this._sanitizer.sanitize(He.RESOURCE_URL,e);if(!i)throw Ox(e);let r=this._cachedIconsByUrl.get(i);return r?et(Jl(r)):this._loadSvgIconFromConfig(new Ln(e,null)).pipe(bi(o=>this._cachedIconsByUrl.set(i,o)),fe(o=>Jl(o)))}getNamedSvgIcon(e,i=""){let r=Px(i,e),o=this._svgIconConfigs.get(r);if(o)return this._getSvgFromConfig(o);if(o=this._getIconConfigFromResolvers(i,e),o)return this._svgIconConfigs.set(r,o),this._getSvgFromConfig(o);let a=this._iconSetConfigs.get(i);return a?this._getSvgFromIconSetConfigs(e,a):Od(Rx(r))}ngOnDestroy(){this._resolvers=[],this._svgIconConfigs.clear(),this._iconSetConfigs.clear(),this._cachedIconsByUrl.clear()}_getSvgFromConfig(e){return e.svgText?et(Jl(this._svgElementFromConfig(e))):this._loadSvgIconFromConfig(e).pipe(fe(i=>Jl(i)))}_getSvgFromIconSetConfigs(e,i){let r=this._extractIconWithNameFromAnySet(e,i);if(r)return et(r);let o=i.filter(a=>!a.svgText).map(a=>this._loadSvgIconSetFromConfig(a).pipe(ws(s=>{let l=`Loading icon set URL: ${this._sanitizer.sanitize(He.RESOURCE_URL,a.url)} failed: ${s.message}`;return this._errorHandler.handleError(new Error(l)),et(null)})));return mo(o).pipe(fe(()=>{let a=this._extractIconWithNameFromAnySet(e,i);if(!a)throw Rx(e);return a}))}_extractIconWithNameFromAnySet(e,i){for(let r=i.length-1;r>=0;r--){let o=i[r];if(o.svgText&&o.svgText.toString().indexOf(e)>-1){let a=this._svgElementFromConfig(o),s=this._extractSvgIconFromSet(a,e,o.options);if(s)return s}}return null}_loadSvgIconFromConfig(e){return this._fetchIcon(e).pipe(bi(i=>e.svgText=i),fe(()=>this._svgElementFromConfig(e)))}_loadSvgIconSetFromConfig(e){return e.svgText?et(null):this._fetchIcon(e).pipe(bi(i=>e.svgText=i))}_extractSvgIconFromSet(e,i,r){let o=e.querySelector(`[id="${i}"]`);if(!o)return null;let a=o.cloneNode(!0);if(a.removeAttribute("id"),a.nodeName.toLowerCase()==="svg")return this._setSvgAttributes(a,r);if(a.nodeName.toLowerCase()==="symbol")return this._setSvgAttributes(this._toSvgElement(a),r);let s=this._svgElementFromString(qi("<svg></svg>"));return s.appendChild(a),this._setSvgAttributes(s,r)}_svgElementFromString(e){let i=this._document.createElement("DIV");i.innerHTML=e;let r=i.querySelector("svg");if(!r)throw Error("<svg> tag not found");return r}_toSvgElement(e){let i=this._svgElementFromString(qi("<svg></svg>")),r=e.attributes;for(let o=0;o<r.length;o++){let{name:a,value:s}=r[o],c=a.toLowerCase();c!=="id"&&!c.startsWith("on")&&i.setAttribute(a,s)}for(let o=0;o<e.childNodes.length;o++)e.childNodes[o].nodeType===this._document.ELEMENT_NODE&&i.appendChild(e.childNodes[o].cloneNode(!0));return i}_setSvgAttributes(e,i){return e.setAttribute("fit",""),e.setAttribute("height","100%"),e.setAttribute("width","100%"),e.setAttribute("preserveAspectRatio","xMidYMid meet"),e.setAttribute("focusable","false"),i&&i.viewBox&&e.setAttribute("viewBox",i.viewBox),e}_fetchIcon(e){let{url:i,options:r}=e,o=r?.withCredentials??!1;if(!this._httpClient)throw vR();if(i==null)throw Error(`Cannot fetch icon from URL "${i}".`);let a=this._sanitizer.sanitize(He.RESOURCE_URL,i);if(!a)throw Ox(i);let s=this._inProgressUrlFetches.get(a);if(s)return s;let c=this._httpClient.get(a,{responseType:"text",withCredentials:o}).pipe(fe(l=>qi(l)),ho(()=>this._inProgressUrlFetches.delete(a)),go());return this._inProgressUrlFetches.set(a,c),c}_addSvgIconConfig(e,i,r){return this._svgIconConfigs.set(Px(e,i),r),this}_addSvgIconSetConfig(e,i){let r=this._iconSetConfigs.get(e);return r?r.push(i):this._iconSetConfigs.set(e,[i]),this}_svgElementFromConfig(e){if(!e.svgElement){let i=this._svgElementFromString(e.svgText);this._setSvgAttributes(i,e.options),e.svgElement=i}return e.svgElement}_getIconConfigFromResolvers(e,i){for(let r=0;r<this._resolvers.length;r++){let o=this._resolvers[r](i,e);if(o)return yR(o)?new Ln(o.url,null,o.options):new Ln(o,null)}}static \u0275fac=function(i){return new(i||t)(F(hf,8),F(ma),F(D,8),F(rt))};static \u0275prov=Z({token:t,factory:t.\u0275fac,providedIn:"root"})}return t})();function Jl(t){return t.cloneNode(!0)}function Px(t,n){return t+":"+n}function yR(t){return!!(t.url&&t.options)}function bR(t){let n=null,e=!1;return t.fonts&&typeof t.fonts.forEach=="function"&&t.fonts.forEach(i=>{let r=i.family.replace(/['"]/g,"").trim().toLowerCase();(r==="material icons"||r.startsWith("material icons "))&&(e=!0),r.startsWith("material symbols rounded")?n="rounded":r.startsWith("material symbols sharp")?n="sharp":r.startsWith("material symbols")&&(n="outlined")}),[n&&!e?`material-symbols-${n}`:"material-icons","mat-ligature-font"]}var _R=new g("MAT_ICON_DEFAULT_OPTIONS"),wR=new g("mat-icon-location",{providedIn:"root",factory:()=>{let t=m(D),n=t?t.location:null;return{getPathname:()=>n?n.pathname+n.search:""}}}),Lx=["clip-path","color-profile","src","cursor","fill","filter","marker","marker-start","marker-mid","marker-end","mask","stroke"],CR=Lx.map(t=>`[${t}]`).join(", "),xR=/^url\(['"]?#(.*?)['"]?\)$/,td=(()=>{class t{_elementRef=m(H);_iconRegistry=m(ed);_location=m(wR);_errorHandler=m(rt);_defaultColor;get color(){return this._color||this._defaultColor}set color(e){this._color=e}_color;inline=!1;get svgIcon(){return this._svgIcon}set svgIcon(e){e!==this._svgIcon&&(e?this._updateSvgIcon(e):this._svgIcon&&this._clearSvgElement(),this._svgIcon=e)}_svgIcon;get fontSet(){return this._fontSet}set fontSet(e){let i=this._cleanupFontValue(e);i!==this._fontSet&&(this._fontSet=i,this._updateFontIconClasses())}_fontSet;get fontIcon(){return this._fontIcon}set fontIcon(e){let i=this._cleanupFontValue(e);i!==this._fontIcon&&(this._fontIcon=i,this._updateFontIconClasses())}_fontIcon;_previousFontSetClass=[];_previousFontIconClass;_svgName=null;_svgNamespace=null;_previousPath;_elementsWithExternalReferences;_currentIconFetch=ge.EMPTY;constructor(){let e=m(new cl("aria-hidden"),{optional:!0}),i=m(_R,{optional:!0});i&&(i.color&&(this.color=this._defaultColor=i.color),i.fontSet&&(this.fontSet=i.fontSet)),e||this._elementRef.nativeElement.setAttribute("aria-hidden","true")}_splitIconName(e){if(!e)return["",""];let i=e.split(":");switch(i.length){case 1:return["",i[0]];case 2:return i;default:throw Error(`Invalid icon name: "${e}"`)}}ngOnInit(){this._updateFontIconClasses()}ngAfterViewChecked(){let e=this._elementsWithExternalReferences;if(e&&e.size){let i=this._location.getPathname();i!==this._previousPath&&(this._previousPath=i,this._prependPathToReferences(i))}}ngOnDestroy(){this._currentIconFetch.unsubscribe(),this._elementsWithExternalReferences&&this._elementsWithExternalReferences.clear()}_usingFontIcon(){return!this.svgIcon}_setSvgElement(e){this._clearSvgElement();let i=this._location.getPathname();this._previousPath=i,this._cacheChildrenWithExternalReferences(e),this._prependPathToReferences(i),this._elementRef.nativeElement.appendChild(e)}_clearSvgElement(){let e=this._elementRef.nativeElement,i=e.childNodes.length;for(this._elementsWithExternalReferences&&this._elementsWithExternalReferences.clear();i--;){let r=e.childNodes[i];(r.nodeType!==1||r.nodeName.toLowerCase()==="svg")&&r.remove()}}_updateFontIconClasses(){if(!this._usingFontIcon())return;let e=this._elementRef.nativeElement,i=(this.fontSet?this._iconRegistry.classNameForFontAlias(this.fontSet).split(/ +/):this._iconRegistry.getDefaultFontSetClass()).filter(r=>r.length>0);this._previousFontSetClass.forEach(r=>e.classList.remove(r)),i.forEach(r=>e.classList.add(r)),this._previousFontSetClass=i,this.fontIcon!==this._previousFontIconClass&&!i.includes("mat-ligature-font")&&(this._previousFontIconClass&&e.classList.remove(this._previousFontIconClass),this.fontIcon&&e.classList.add(this.fontIcon),this._previousFontIconClass=this.fontIcon)}_cleanupFontValue(e){return typeof e=="string"?e.trim().split(" ")[0]:e}_prependPathToReferences(e){let i=this._elementsWithExternalReferences,r=e.startsWith("//")?`/.${e}`:e;i&&i.forEach((o,a)=>{o.forEach(s=>{a.setAttribute(s.name,`url('${r}#${s.value}')`)})})}_cacheChildrenWithExternalReferences(e){let i=e.querySelectorAll(CR),r=this._elementsWithExternalReferences=this._elementsWithExternalReferences||new Map;for(let o=0;o<i.length;o++)Lx.forEach(a=>{let s=i[o],c=s.getAttribute(a),l=c?c.match(xR):null;if(l){let d=r.get(s);d||(d=[],r.set(s,d)),d.push({name:a,value:l[1]})}})}_updateSvgIcon(e){if(this._svgNamespace=null,this._svgName=null,this._currentIconFetch.unsubscribe(),e){let[i,r]=this._splitIconName(e);i&&(this._svgNamespace=i),r&&(this._svgName=r),this._currentIconFetch=this._iconRegistry.getNamedSvgIcon(r,i).pipe(fo(1)).subscribe(o=>this._setSvgElement(o),o=>{let a=`Error retrieving icon ${i}:${r}! ${o.message}`;this._errorHandler.handleError(new Error(a))})}}static \u0275fac=function(i){return new(i||t)};static \u0275cmp=(function(){return Q({type:t,selectors:[["mat-icon"]],hostAttrs:["role","img",1,"mat-icon","notranslate"],hostVars:10,hostBindings:function(r,o){r&2&&(we("data-mat-icon-type",o._usingFontIcon()?"font":"svg")("data-mat-icon-name",o._svgName||o.fontIcon)("data-mat-icon-namespace",o._svgNamespace||o.fontSet)("fontIcon",o._usingFontIcon()?o.fontIcon:null),Rn(o.color?"mat-"+o.color:""),ae("mat-icon-inline",o.inline)("mat-icon-no-color",o.color!=="primary"&&o.color!=="accent"&&o.color!=="warn"))},inputs:{color:"color",inline:[2,"inline","inline",he],svgIcon:"svgIcon",fontSet:"fontSet",fontIcon:"fontIcon"},exportAs:["matIcon"],ngContentSelectors:["*"],decls:1,vars:0,template:function(r,o){r&1&&(Xe(),re(0))},styles:[`mat-icon, mat-icon.mat-primary, mat-icon.mat-accent, mat-icon.mat-warn {
  color: var(--%NS%mat-icon-color, inherit);
}

.mat-icon {
  -webkit-user-select: none;
  user-select: none;
  background-repeat: no-repeat;
  display: inline-block;
  fill: currentColor;
  height: 24px;
  width: 24px;
  overflow: hidden;
}
.mat-icon.mat-icon-inline {
  font-size: inherit;
  height: inherit;
  line-height: inherit;
  width: inherit;
}
.mat-icon.mat-ligature-font[fontIcon]::before {
  content: attr(fontIcon);
}

[dir=rtl] .mat-icon-rtl-mirror {
  transform: scale(-1, 1);
}

.mat-form-field:not(.mat-form-field-appearance-legacy) .mat-form-field-prefix .mat-icon,
.mat-form-field:not(.mat-form-field-appearance-legacy) .mat-form-field-suffix .mat-icon {
  display: block;
}
.mat-form-field:not(.mat-form-field-appearance-legacy) .mat-form-field-prefix .mat-icon-button .mat-icon,
.mat-form-field:not(.mat-form-field-appearance-legacy) .mat-form-field-suffix .mat-icon-button .mat-icon {
  margin: auto;
}
`],encapsulation:2})})()}return t})(),nd=(()=>{class t{static \u0275fac=function(i){return new(i||t)};static \u0275mod=X({type:t});static \u0275inj=K({imports:[Re]})}return t})();var ER=(()=>{class t{static \u0275fac=function(i){return new(i||t)};static \u0275cmp=Q({type:t,selectors:[["ng-component"]],hostAttrs:["cdk-text-field-style-loader",""],decls:0,vars:0,template:function(i,r){},styles:[`textarea.cdk-textarea-autosize {
  resize: none;
}

textarea.cdk-textarea-autosize-measuring {
  padding: 2px 0 !important;
  box-sizing: content-box !important;
  height: auto !important;
  overflow: hidden !important;
}

textarea.cdk-textarea-autosize-measuring-firefox {
  padding: 2px 0 !important;
  box-sizing: content-box !important;
  height: 0 !important;
}

@keyframes cdk-text-field-autofill-start { /*!*/ }
@keyframes cdk-text-field-autofill-end { /*!*/ }
.cdk-text-field-autofill-monitored:-webkit-autofill {
  animation: cdk-text-field-autofill-start 0s 1ms;
}

.cdk-text-field-autofill-monitored:not(:-webkit-autofill) {
  animation: cdk-text-field-autofill-end 0s 1ms;
}
`],encapsulation:2})}return t})(),SR={passive:!0},jx=(()=>{class t{_platform=m(pe);_ngZone=m(k);_renderer=m(Pe).createRenderer(null,null);_styleLoader=m(mt);_monitoredElements=new Map;monitor(e){if(!this._platform.isBrowser)return vi;this._styleLoader.load(ER);let i=Tt(e),r=this._monitoredElements.get(i);if(r)return r.subject;let o=new x,a="cdk-text-field-autofilled",s=l=>{l.animationName==="cdk-text-field-autofill-start"&&!i.classList.contains(a)?(i.classList.add(a),this._ngZone.run(()=>o.next({target:l.target,isAutofilled:!0}))):l.animationName==="cdk-text-field-autofill-end"&&i.classList.contains(a)&&(i.classList.remove(a),this._ngZone.run(()=>o.next({target:l.target,isAutofilled:!1})))},c=this._ngZone.runOutsideAngular(()=>(i.classList.add("cdk-text-field-autofill-monitored"),this._renderer.listen(i,"animationstart",s,SR)));return this._monitoredElements.set(i,{subject:o,unlisten:c}),o}stopMonitoring(e){let i=Tt(e),r=this._monitoredElements.get(i);r&&(r.unlisten(),r.subject.complete(),i.classList.remove("cdk-text-field-autofill-monitored"),i.classList.remove("cdk-text-field-autofilled"),this._monitoredElements.delete(i))}ngOnDestroy(){this._monitoredElements.forEach((e,i)=>this.stopMonitoring(i))}static \u0275fac=function(i){return new(i||t)};static \u0275prov=R({token:t,factory:t.\u0275fac})}return t})();var Bx=(()=>{class t{static \u0275fac=function(i){return new(i||t)};static \u0275mod=X({type:t});static \u0275inj=K({})}return t})();var Hx=new g("MAT_INPUT_VALUE_ACCESSOR");var DR=["button","checkbox","file","hidden","image","radio","range","reset","submit"],IR=new g("MAT_INPUT_CONFIG"),zx=(()=>{class t{_elementRef=m(H);_platform=m(pe);ngControl=m(Na,{optional:!0,self:!0});_autofillMonitor=m(jx);_ngZone=m(k);_formField=m(Yf,{optional:!0});_renderer=m(Ae);_uid=m(_t).getId("mat-input-");_previousNativeValue;_inputValueAccessor;_signalBasedValueAccessor;_previousPlaceholder=null;_errorStateTracker;_config=m(IR,{optional:!0});_cleanupIosKeyup;_cleanupWebkitWheel;_isServer=!1;_isNativeSelect=!1;_isTextarea=!1;_isInFormField=!1;focused=!1;stateChanges=new x;controlType="mat-input";autofilled=!1;get disabled(){return this._disabled}set disabled(e){this._disabled=Fn(e),this.focused&&(this.focused=!1,this.stateChanges.next())}_disabled=!1;get id(){return this._id}set id(e){this._id=e||this._uid}_id;placeholder;name;get required(){return this._required??this.ngControl?.control?.hasValidator(Yr.required)??!1}set required(e){this._required=Fn(e)}_required;get type(){return this._type}set type(e){this._type=e||"text",this._validateType(),!this._isTextarea&&Mf().has(this._type)&&(this._elementRef.nativeElement.type=this._type)}_type="text";get errorStateMatcher(){return this._errorStateTracker.matcher}set errorStateMatcher(e){this._errorStateTracker.matcher=e}userAriaDescribedBy;get value(){return this._signalBasedValueAccessor?this._signalBasedValueAccessor.value():this._inputValueAccessor.value}set value(e){e!==this.value&&(this._signalBasedValueAccessor?this._signalBasedValueAccessor.value.set(e):this._inputValueAccessor.value=e,this.stateChanges.next())}get readonly(){return this._readonly}set readonly(e){this._readonly=Fn(e)}_readonly=!1;disabledInteractive;get errorState(){return this._errorStateTracker.errorState}set errorState(e){this._errorStateTracker.errorState=e}_neverEmptyInputTypes=["date","datetime","datetime-local","month","time","week"].filter(e=>Mf().has(e));constructor(){let e=m(ql,{optional:!0}),i=m(Yl,{optional:!0}),r=m(Kl),o=m(Hx,{optional:!0,self:!0}),a=m(px,{optional:!0,self:!0}),s=this._elementRef.nativeElement,c=s.nodeName.toLowerCase();o?Dt(o.value)?this._signalBasedValueAccessor=o:this._inputValueAccessor=o:this._inputValueAccessor=s,this._previousNativeValue=this.value,this.id=this.id,this._platform.IOS&&this._ngZone.runOutsideAngular(()=>{this._cleanupIosKeyup=this._renderer.listen(s,"keyup",this._iOSKeyupListener)}),this._errorStateTracker=new Zl(r,a||this.ngControl,i,e,this.stateChanges),this._isServer=!this._platform.isBrowser,this._isNativeSelect=c==="select",this._isTextarea=c==="textarea",this._isInFormField=!!this._formField,this.disabledInteractive=this._config?.disabledInteractive||!1,this._isNativeSelect&&(this.controlType=s.multiple?"mat-native-select-multiple":"mat-native-select"),this._signalBasedValueAccessor&&Vt(()=>{this._signalBasedValueAccessor.value(),this.stateChanges.next()})}ngAfterViewInit(){this._platform.isBrowser&&this._autofillMonitor.monitor(this._elementRef.nativeElement).subscribe(e=>{this.autofilled=e.isAutofilled,this.stateChanges.next()})}ngOnChanges(){this.stateChanges.next()}ngOnDestroy(){this.stateChanges.complete(),this._platform.isBrowser&&this._autofillMonitor.stopMonitoring(this._elementRef.nativeElement),this._cleanupIosKeyup?.(),this._cleanupWebkitWheel?.()}ngDoCheck(){this.ngControl&&(this.updateErrorState(),this.ngControl.disabled!==null&&this.ngControl.disabled!==this.disabled&&(this.disabled=this.ngControl.disabled,this.stateChanges.next())),this._dirtyCheckNativeValue(),this._dirtyCheckPlaceholder()}focus(e){this._elementRef.nativeElement.focus(e)}updateErrorState(){this._errorStateTracker.updateErrorState()}_focusChanged(e){if(e!==this.focused){if(!this._isNativeSelect&&e&&this.disabled&&this.disabledInteractive){let i=this._elementRef.nativeElement;i.type==="number"?(i.type="text",i.setSelectionRange(0,0),i.type="number"):i.setSelectionRange(0,0)}this.focused=e,this.stateChanges.next()}}_onInput(){}_dirtyCheckNativeValue(){let e=this._elementRef.nativeElement.value;this._previousNativeValue!==e&&(this._previousNativeValue=e,this.stateChanges.next())}_dirtyCheckPlaceholder(){let e=this._getPlaceholder();if(e!==this._previousPlaceholder){let i=this._elementRef.nativeElement;this._previousPlaceholder=e,e?i.setAttribute("placeholder",e):i.removeAttribute("placeholder")}}_getPlaceholder(){return this.placeholder||null}_validateType(){DR.indexOf(this._type)>-1}_isNeverEmpty(){return this._neverEmptyInputTypes.indexOf(this._type)>-1}_isBadInput(){let e=this._elementRef.nativeElement.validity;return e&&e.badInput}get empty(){return!this._isNeverEmpty()&&!this._elementRef.nativeElement.value&&!this._isBadInput()&&!this.autofilled}get shouldLabelFloat(){if(this._isNativeSelect){let e=this._elementRef.nativeElement,i=e.options[0];return this.focused||e.multiple||!this.empty||!!(e.selectedIndex>-1&&i&&i.label)}else return this.focused&&!this.disabled||!this.empty}get describedByIds(){return this._elementRef.nativeElement.getAttribute("aria-describedby")?.split(" ")||[]}setDescribedByIds(e){let i=this._elementRef.nativeElement;e.length?i.setAttribute("aria-describedby",e.join(" ")):i.removeAttribute("aria-describedby")}onContainerClick(){this.focused||this.focus()}_isInlineSelect(){let e=this._elementRef.nativeElement;return this._isNativeSelect&&(e.multiple||e.size>1)}_iOSKeyupListener=e=>{let i=e.target;!i.value&&i.selectionStart===0&&i.selectionEnd===0&&(i.setSelectionRange(1,1),i.setSelectionRange(0,0))};_getReadonlyAttribute(){return this._isNativeSelect?null:this.readonly||this.disabled&&this.disabledInteractive?"true":null}static \u0275fac=function(i){return new(i||t)};static \u0275dir=L({type:t,selectors:[["input","matInput",""],["textarea","matInput",""],["select","matNativeControl",""],["input","matNativeControl",""],["textarea","matNativeControl",""]],hostAttrs:[1,"mat-mdc-input-element"],hostVars:21,hostBindings:function(i,r){i&1&&me("focus",function(){return r._focusChanged(!0)})("blur",function(){return r._focusChanged(!1)})("input",function(){return r._onInput()}),i&2&&(hn("id",r.id)("disabled",r.disabled&&!r.disabledInteractive)("required",r.required),we("name",r.name||null)("readonly",r._getReadonlyAttribute())("aria-disabled",r.disabled&&r.disabledInteractive?"true":null)("aria-invalid",r.empty&&r.required?null:r.errorState)("aria-required",r.required)("id",r.id),ae("mat-input-server",r._isServer)("mat-mdc-form-field-textarea-control",r._isInFormField&&r._isTextarea)("mat-mdc-form-field-input-control",r._isInFormField)("mat-mdc-input-disabled-interactive",r.disabledInteractive)("mdc-text-field__input",r._isInFormField)("mat-mdc-native-select-inline",r._isInlineSelect()))},inputs:{disabled:"disabled",id:"id",placeholder:"placeholder",name:"name",required:"required",type:"type",errorStateMatcher:"errorStateMatcher",userAriaDescribedBy:[0,"aria-describedby","userAriaDescribedBy"],value:"value",readonly:"readonly",disabledInteractive:[2,"disabledInteractive","disabledInteractive",he]},exportAs:["matInput"],features:[Qe([{provide:qf,useExisting:t}]),Bt]})}return t})(),Ux=(()=>{class t{static \u0275fac=function(i){return new(i||t)};static \u0275mod=X({type:t});static \u0275inj=K({imports:[ka,ka,Bx,Re]})}return t})();var NR=20,Xr=(()=>{class t{_ngZone=m(k);_platform=m(pe);_renderer=m(Pe).createRenderer(null,null);_cleanupGlobalListener;_scrolled=new x;_scrolledCount=0;scrollContainers=new Map;register(e){this.scrollContainers.has(e)||this.scrollContainers.set(e,e.elementScrolled().subscribe(()=>this._scrolled.next(e)))}deregister(e){let i=this.scrollContainers.get(e);i&&(i.unsubscribe(),this.scrollContainers.delete(e))}scrolled(e=NR){return this._platform.isBrowser?new $(i=>{this._cleanupGlobalListener||(this._cleanupGlobalListener=this._ngZone.runOutsideAngular(()=>this._renderer.listen("document","scroll",()=>this._scrolled.next())));let r=e>0?this._scrolled.pipe(_s(e)).subscribe(i):this._scrolled.subscribe(i);return this._scrolledCount++,()=>{r.unsubscribe(),this._scrolledCount--,this._scrolledCount||(this._cleanupGlobalListener?.(),this._cleanupGlobalListener=void 0)}}):et()}ngOnDestroy(){this._cleanupGlobalListener?.(),this._cleanupGlobalListener=void 0,this.scrollContainers.forEach((e,i)=>this.deregister(i)),this._scrolled.complete()}ancestorScrolled(e,i){let r=this.getAncestorScrollContainers(e);return this.scrolled(i).pipe(st(o=>!o||r.indexOf(o)>-1))}getAncestorScrollContainers(e){let i=[];return this.scrollContainers.forEach((r,o)=>{this._targetContainsElement(o,e)&&i.push(o)}),i}_targetContainsElement(e,i){let r=Tt(i),o=e.getElementRef().nativeElement;do if(r==o)return!0;while(r=r.parentElement);return!1}static \u0275fac=function(i){return new(i||t)};static \u0275prov=R({token:t,factory:t.\u0275fac})}return t})();var TR=20,Qr=(()=>{class t{_platform=m(pe);_listeners;_viewportSize=null;_change=new x;_document=m(D);constructor(){let e=m(k),i=m(Pe).createRenderer(null,null);e.runOutsideAngular(()=>{if(this._platform.isBrowser){let r=o=>this._change.next(o);this._listeners=[i.listen("window","resize",r),i.listen("window","orientationchange",r)]}this.change().subscribe(()=>this._viewportSize=null)})}ngOnDestroy(){this._listeners?.forEach(e=>e()),this._change.complete()}getViewportSize(){this._viewportSize||this._updateViewportSize();let e={width:this._viewportSize.width,height:this._viewportSize.height};return this._platform.isBrowser||(this._viewportSize=null),e}getViewportRect(){let e=this.getViewportScrollPosition(),{width:i,height:r}=this.getViewportSize();return{top:e.top,left:e.left,bottom:e.top+r,right:e.left+i,height:r,width:i}}getViewportScrollPosition(){if(!this._platform.isBrowser)return{top:0,left:0};let e=this._document,i=this._getWindow(),r=e.documentElement,o=r.getBoundingClientRect(),a=-o.top||e.body?.scrollTop||i.scrollY||r.scrollTop||0,s=-o.left||e.body?.scrollLeft||i.scrollX||r.scrollLeft||0;return{top:a,left:s}}change(e=TR){return e>0?this._change.pipe(_s(e)):this._change}_getWindow(){return this._document.defaultView||window}_updateViewportSize(){let e=this._getWindow();this._viewportSize=this._platform.isBrowser?{width:e.innerWidth,height:e.innerHeight}:{width:0,height:0}}static \u0275fac=function(i){return new(i||t)};static \u0275prov=R({token:t,factory:t.\u0275fac})}return t})();var Ra=(()=>{class t{static \u0275fac=function(i){return new(i||t)};static \u0275mod=X({type:t});static \u0275inj=K({})}return t})(),th=(()=>{class t{static \u0275fac=function(i){return new(i||t)};static \u0275mod=X({type:t});static \u0275inj=K({imports:[Re,Ra,Re,Ra]})}return t})();var Oa=class{_attachedHost=null;attach(n){return this._attachedHost=n,n.attach(this)}detach(){let n=this._attachedHost;n!=null&&(this._attachedHost=null,n.detach())}get isAttached(){return this._attachedHost!=null}setAttachedHost(n){this._attachedHost=n}},si=class extends Oa{component;viewContainerRef;injector;projectableNodes;bindings;directives;constructor(n,e,i,r,o,a){super(),this.component=n,this.viewContainerRef=e,this.injector=i,this.projectableNodes=r,this.bindings=o||null,this.directives=a||null}},Jr=class extends Oa{templateRef;viewContainerRef;context;injector;constructor(n,e,i,r){super(),this.templateRef=n,this.viewContainerRef=e,this.context=i,this.injector=r}get origin(){return this.templateRef.elementRef}attach(n,e=this.context){return this.context=e,super.attach(n)}detach(){return this.context=void 0,super.detach()}},nh=class extends Oa{element;constructor(n){super(),this.element=n instanceof H?n.nativeElement:n}},eo=class{_attachedPortal=null;_disposeFn=null;_isDisposed=!1;hasAttached(){return!!this._attachedPortal}attach(n){if(n instanceof si)return this._attachedPortal=n,this.attachComponentPortal(n);if(n instanceof Jr)return this._attachedPortal=n,this.attachTemplatePortal(n);if(this.attachDomPortal&&n instanceof nh)return this._attachedPortal=n,this.attachDomPortal(n)}attachDomPortal=null;detach(){this._attachedPortal&&(this._attachedPortal.setAttachedHost(null),this._attachedPortal=null),this._invokeDisposeFn()}dispose(){this.hasAttached()&&this.detach(),this._invokeDisposeFn(),this._isDisposed=!0}setDisposeFn(n){this._disposeFn=n}_invokeDisposeFn(){this._disposeFn&&(this._disposeFn(),this._disposeFn=null)}},id=class extends eo{outletElement;_appRef;_defaultInjector;constructor(n,e,i){super(),this.outletElement=n,this._appRef=e,this._defaultInjector=i}attachComponentPortal(n){let e;if(n.viewContainerRef){let i=n.injector||n.viewContainerRef.injector,r=i.get(Jn,null,{optional:!0})||void 0;e=n.viewContainerRef.createComponent(n.component,{index:n.viewContainerRef.length,injector:i,ngModuleRef:r,projectableNodes:n.projectableNodes||void 0,bindings:n.bindings||void 0,directives:n.directives||void 0}),this.setDisposeFn(()=>e.destroy())}else{let i=this._appRef,r=n.injector||this._defaultInjector||B.NULL,o=r.get(Oe,i.injector);e=ll(n.component,{elementInjector:r,environmentInjector:o,projectableNodes:n.projectableNodes||void 0,bindings:n.bindings||void 0,directives:n.directives||void 0}),i.attachView(e.hostView),this.setDisposeFn(()=>{i.viewCount>0&&i.detachView(e.hostView),e.destroy()})}return this.outletElement.appendChild(this._getComponentRootNode(e)),this._attachedPortal=n,e}attachTemplatePortal(n){let e=n.viewContainerRef,i=e.createEmbeddedView(n.templateRef,n.context,{injector:n.injector});return i.rootNodes.forEach(r=>this.outletElement.appendChild(r)),i.detectChanges(),this.setDisposeFn(()=>{let r=e.indexOf(i);r!==-1&&e.remove(r)}),this._attachedPortal=n,i}attachDomPortal=n=>{let e=n.element;e.parentNode;let i=this.outletElement.ownerDocument.createComment("dom-portal");e.parentNode.insertBefore(i,e),this.outletElement.appendChild(e),this._attachedPortal=n,super.setDisposeFn(()=>{i.parentNode&&i.parentNode.replaceChild(e,i)})};dispose(){super.dispose(),this.outletElement.remove()}_getComponentRootNode(n){return n.hostView.rootNodes[0]}};var ih=(()=>{class t extends eo{_moduleRef=m(Jn,{optional:!0});_document=m(D);_viewContainerRef=m(Ht);_isInitialized=!1;_attachedRef=null;get portal(){return this._attachedPortal}set portal(e){this.hasAttached()&&!e&&!this._isInitialized||(this.hasAttached()&&super.detach(),e&&super.attach(e),this._attachedPortal=e||null)}attached=new _e;get attachedRef(){return this._attachedRef}ngOnInit(){this._isInitialized=!0}ngOnDestroy(){super.dispose(),this._attachedRef=this._attachedPortal=null}attachComponentPortal(e){e.setAttachedHost(this);let i=e.viewContainerRef!=null?e.viewContainerRef:this._viewContainerRef,r=i.createComponent(e.component,{index:i.length,injector:e.injector||i.injector,projectableNodes:e.projectableNodes||void 0,ngModuleRef:this._moduleRef||void 0,bindings:e.bindings||void 0,directives:e.directives||void 0});return i!==this._viewContainerRef&&this._insertContent(r.hostView.rootNodes[0]),super.setDisposeFn(()=>r.destroy()),this._attachedPortal=e,this._attachedRef=r,this.attached.emit(r),r}attachTemplatePortal(e){e.setAttachedHost(this);let i=this._viewContainerRef.createEmbeddedView(e.templateRef,e.context,{injector:e.injector});return super.setDisposeFn(()=>this._viewContainerRef.clear()),this._attachedPortal=e,this._attachedRef=i,this.attached.emit(i),i}attachDomPortal=e=>{let i=e.element;i.parentNode;let r=this._document.createComment("dom-portal");e.setAttachedHost(this),i.parentNode.insertBefore(r,i),this._insertContent(i),this._attachedPortal=e,super.setDisposeFn(()=>r.parentNode?.replaceChild(i,r))};_insertContent(e){let i=this._viewContainerRef.element.nativeElement;i.nodeType===i.ELEMENT_NODE?i.appendChild(e):i.parentNode?.insertBefore(e,i)}static \u0275fac=(()=>{let e;return function(r){return(e||(e=Mt(t)))(r||t)}})();static \u0275dir=L({type:t,selectors:[["","cdkPortalOutlet",""]],inputs:{portal:[0,"cdkPortalOutlet","portal"]},outputs:{attached:"attached"},exportAs:["cdkPortalOutlet"],features:[Ie]})}return t})(),rh=(()=>{class t{static \u0275fac=function(i){return new(i||t)};static \u0275mod=X({type:t});static \u0275inj=K({})}return t})();var $x=EC();function Xx(t){return new rd(t.get(Qr),t.get(D))}var rd=class{_viewportRuler;_previousHTMLStyles={top:"",left:""};_previousScrollPosition;_isEnabled=!1;_document;constructor(n,e){this._viewportRuler=n,this._document=e}attach(){}enable(){if(this._canBeEnabled()){let n=this._document.documentElement;this._previousScrollPosition=this._viewportRuler.getViewportScrollPosition(),this._previousHTMLStyles.left=n.style.left||"",this._previousHTMLStyles.top=n.style.top||"",n.style.left=ke(-this._previousScrollPosition.left),n.style.top=ke(-this._previousScrollPosition.top),n.classList.add("cdk-global-scrollblock"),this._isEnabled=!0}}disable(){if(this._isEnabled){let n=this._document.documentElement,e=this._document.body,i=n.style,r=e.style,o=i.scrollBehavior||"",a=r.scrollBehavior||"";this._isEnabled=!1,i.left=this._previousHTMLStyles.left,i.top=this._previousHTMLStyles.top,n.classList.remove("cdk-global-scrollblock"),$x&&(i.scrollBehavior=r.scrollBehavior="auto"),window.scroll(this._previousScrollPosition.left,this._previousScrollPosition.top),$x&&(i.scrollBehavior=o,r.scrollBehavior=a)}}_canBeEnabled(){if(this._document.documentElement.classList.contains("cdk-global-scrollblock")||this._isEnabled)return!1;let e=this._document.documentElement,i=this._viewportRuler.getViewportSize();return e.scrollHeight>i.height||e.scrollWidth>i.width}};function Qx(t,n){return new od(t.get(Xr),t.get(k),t.get(Qr),n)}var od=class{_scrollDispatcher;_ngZone;_viewportRuler;_config;_scrollSubscription=null;_overlayRef;_initialScrollPosition;constructor(n,e,i,r){this._scrollDispatcher=n,this._ngZone=e,this._viewportRuler=i,this._config=r}attach(n){this._overlayRef,this._overlayRef=n}enable(){if(this._scrollSubscription)return;let n=this._scrollDispatcher.scrolled(0).pipe(st(e=>!e||!this._overlayRef.overlayElement.contains(e.getElementRef().nativeElement)));this._config&&this._config.threshold&&this._config.threshold>1?(this._initialScrollPosition=this._viewportRuler.getViewportScrollPosition().top,this._scrollSubscription=n.subscribe(()=>{let e=this._viewportRuler.getViewportScrollPosition().top;Math.abs(e-this._initialScrollPosition)>this._config.threshold?this._detach():this._overlayRef.updatePosition()})):this._scrollSubscription=n.subscribe(this._detach)}disable(){this._scrollSubscription&&(this._scrollSubscription.unsubscribe(),this._scrollSubscription=null)}detach(){this.disable(),this._overlayRef=null}_detach=()=>{this.disable(),this._overlayRef.hasAttached()&&this._ngZone.run(()=>this._overlayRef.detach())}};var Fa=class{enable(){}disable(){}attach(){}};function ah(t,n){return n.some(e=>{let i=t.bottom<e.top,r=t.top>e.bottom,o=t.right<e.left,a=t.left>e.right;return i||r||o||a})}function Gx(t,n){return n.some(e=>{let i=t.top<e.top,r=t.bottom>e.bottom,o=t.left<e.left,a=t.right>e.right;return i||r||o||a})}function ud(t,n){return new ad(t.get(Xr),t.get(Qr),t.get(k),n)}var ad=class{_scrollDispatcher;_viewportRuler;_ngZone;_config;_scrollSubscription=null;_overlayRef;constructor(n,e,i,r){this._scrollDispatcher=n,this._viewportRuler=e,this._ngZone=i,this._config=r}attach(n){this._overlayRef,this._overlayRef=n}enable(){if(!this._scrollSubscription){let n=this._config?this._config.scrollThrottle:0;this._scrollSubscription=this._scrollDispatcher.scrolled(n).subscribe(()=>{if(this._overlayRef.updatePosition(),this._config&&this._config.autoClose){let e=this._overlayRef.overlayElement.getBoundingClientRect(),{width:i,height:r}=this._viewportRuler.getViewportSize();ah(e,[{width:i,height:r,bottom:r,right:i,top:0,left:0}])&&(this.disable(),this._ngZone.run(()=>this._overlayRef.detach()))}})}}disable(){this._scrollSubscription&&(this._scrollSubscription.unsubscribe(),this._scrollSubscription=null)}detach(){this.disable(),this._overlayRef=null}},Jx=(()=>{class t{_injector=m(B);noop=()=>new Fa;close=e=>Qx(this._injector,e);block=()=>Xx(this._injector);reposition=e=>ud(this._injector,e);static \u0275fac=function(i){return new(i||t)};static \u0275prov=R({token:t,factory:t.\u0275fac})}return t})(),to=class{positionStrategy;scrollStrategy=new Fa;panelClass="";hasBackdrop=!1;backdropClass="cdk-overlay-dark-backdrop";disableAnimations;width;height;minWidth;minHeight;maxWidth;maxHeight;direction;disposeOnNavigation=!1;usePopover;eventPredicate;constructor(n){if(n){let e=Object.keys(n);for(let i of e)n[i]!==void 0&&(this[i]=n[i])}}};var sd=class{connectionPair;scrollableViewProperties;constructor(n,e){this.connectionPair=n,this.scrollableViewProperties=e}};var eE=(()=>{class t{_attachedOverlays=[];_document=m(D);_isAttached=!1;ngOnDestroy(){this.detach()}add(e){this.remove(e),this._attachedOverlays.push(e)}remove(e){let i=this._attachedOverlays.indexOf(e);i>-1&&this._attachedOverlays.splice(i,1),this._attachedOverlays.length===0&&this.detach()}canReceiveEvent(e,i,r){return r.observers.length<1?!1:e.eventPredicate?e.eventPredicate(i):!0}static \u0275fac=function(i){return new(i||t)};static \u0275prov=R({token:t,factory:t.\u0275fac})}return t})(),tE=(()=>{class t extends eE{_ngZone=m(k);_renderer=m(Pe).createRenderer(null,null);_cleanupKeydown;add(e){super.add(e),this._isAttached||(this._ngZone.runOutsideAngular(()=>{this._cleanupKeydown=this._renderer.listen("body","keydown",this._keydownListener)}),this._isAttached=!0)}detach(){this._isAttached&&(this._cleanupKeydown?.(),this._isAttached=!1)}_keydownListener=e=>{let i=this._attachedOverlays;for(let r=i.length-1;r>-1;r--){let o=i[r];if(this.canReceiveEvent(o,e,o._keydownEvents)){this._ngZone.run(()=>o._keydownEvents.next(e));break}}};static \u0275fac=function(i){return new(i||t)};static \u0275prov=R({token:t,factory:t.\u0275fac})}return t})(),nE=(()=>{class t extends eE{_platform=m(pe);_ngZone=m(k);_renderer=m(Pe).createRenderer(null,null);_cursorOriginalValue;_cursorStyleIsSet=!1;_pointerDownEventTarget=null;_cleanups;add(e){if(super.add(e),!this._isAttached){let i=this._document.body,r={capture:!0},o=this._renderer;this._cleanups=this._ngZone.runOutsideAngular(()=>[o.listen(i,"pointerdown",this._pointerDownListener,r),o.listen(i,"click",this._clickListener,r),o.listen(i,"auxclick",this._clickListener,r),o.listen(i,"contextmenu",this._clickListener,r)]),this._platform.IOS&&!this._cursorStyleIsSet&&(this._cursorOriginalValue=i.style.cursor,i.style.cursor="pointer",this._cursorStyleIsSet=!0),this._isAttached=!0}}detach(){this._isAttached&&(this._cleanups?.forEach(e=>e()),this._cleanups=void 0,this._platform.IOS&&this._cursorStyleIsSet&&(this._document.body.style.cursor=this._cursorOriginalValue,this._cursorStyleIsSet=!1),this._isAttached=!1)}_pointerDownListener=e=>{this._pointerDownEventTarget=bt(e)};_clickListener=e=>{let i=bt(e),r=e.type==="click"&&this._pointerDownEventTarget?this._pointerDownEventTarget:i;this._pointerDownEventTarget=null;let o=this._attachedOverlays.slice();for(let a=o.length-1;a>-1;a--){let s=o[a],c=s._outsidePointerEvents;if(!(!s.hasAttached()||!this.canReceiveEvent(s,e,c))){if(Wx(s.overlayElement,i)||Wx(s.overlayElement,r))break;this._ngZone?this._ngZone.run(()=>c.next(e)):c.next(e)}}};static \u0275fac=function(i){return new(i||t)};static \u0275prov=R({token:t,factory:t.\u0275fac})}return t})();function Wx(t,n){let e=typeof ShadowRoot<"u"&&ShadowRoot,i=n;for(;i;){if(i===t)return!0;i=e&&i instanceof ShadowRoot?i.host:i.parentNode}return!1}var iE=(()=>{class t{static \u0275fac=function(i){return new(i||t)};static \u0275cmp=Q({type:t,selectors:[["ng-component"]],hostAttrs:["cdk-overlay-style-loader",""],decls:0,vars:0,template:function(i,r){},styles:[`.cdk-overlay-container, .cdk-global-overlay-wrapper {
  pointer-events: none;
  top: 0;
  left: 0;
  height: 100%;
  width: 100%;
}

.cdk-overlay-container {
  position: fixed;
}
@layer cdk-overlay {
  .cdk-overlay-container {
    z-index: 1000;
  }
}
.cdk-overlay-container:empty {
  display: none;
}

.cdk-global-overlay-wrapper {
  display: flex;
  position: absolute;
}
@layer cdk-overlay {
  .cdk-global-overlay-wrapper {
    z-index: 1000;
  }
}

.cdk-overlay-pane {
  position: absolute;
  pointer-events: auto;
  box-sizing: border-box;
  display: flex;
  max-width: 100%;
  max-height: 100%;
}
@layer cdk-overlay {
  .cdk-overlay-pane {
    z-index: 1000;
  }
}

.cdk-overlay-backdrop {
  position: absolute;
  top: 0;
  bottom: 0;
  left: 0;
  right: 0;
  pointer-events: auto;
  -webkit-tap-highlight-color: transparent;
  opacity: 0;
  touch-action: manipulation;
}
@layer cdk-overlay {
  .cdk-overlay-backdrop {
    z-index: 1000;
    transition: opacity 400ms cubic-bezier(0.25, 0.8, 0.25, 1);
  }
}
@media (prefers-reduced-motion) {
  .cdk-overlay-backdrop {
    transition-duration: 1ms;
  }
}

.cdk-overlay-backdrop-showing {
  opacity: 1;
}
@media (forced-colors: active) {
  .cdk-overlay-backdrop-showing {
    opacity: 0.6;
  }
}

@layer cdk-overlay {
  .cdk-overlay-dark-backdrop {
    background: rgba(0, 0, 0, 0.32);
  }
}

.cdk-overlay-transparent-backdrop {
  transition: visibility 1ms linear, opacity 1ms linear;
  visibility: hidden;
  opacity: 1;
}
.cdk-overlay-transparent-backdrop.cdk-overlay-backdrop-showing, .cdk-high-contrast-active .cdk-overlay-transparent-backdrop {
  opacity: 0;
  visibility: visible;
}

.cdk-overlay-backdrop-noop-animation {
  transition: none;
}

.cdk-overlay-connected-position-bounding-box {
  position: absolute;
  display: flex;
  flex-direction: column;
  min-width: 1px;
  min-height: 1px;
}
@layer cdk-overlay {
  .cdk-overlay-connected-position-bounding-box {
    z-index: 1000;
  }
}

.cdk-global-scrollblock {
  position: fixed;
  width: 100%;
  overflow-y: scroll;
}

.cdk-overlay-popover {
  background: none;
  border: none;
  padding: 0;
  outline: 0;
  overflow: visible;
  position: fixed;
  pointer-events: none;
  white-space: normal;
  color: inherit;
  text-decoration: none;
  width: 100%;
  height: 100%;
  inset: auto;
  top: 0;
  left: 0;
}
.cdk-overlay-popover::backdrop {
  display: none;
}
.cdk-overlay-popover .cdk-overlay-backdrop {
  position: fixed;
  z-index: auto;
}
`],encapsulation:2})}return t})(),rE=(()=>{class t{_platform=m(pe);_containerElement;_document=m(D);_styleLoader=m(mt);ngOnDestroy(){this._containerElement?.remove()}getContainerElement(){return this._loadStyles(),this._containerElement||this._createContainer(),this._containerElement}_createContainer(){let e="cdk-overlay-container";if(this._platform.isBrowser||If()){let r=this._document.querySelectorAll(`.${e}[platform="server"], .${e}[platform="test"]`);for(let o=0;o<r.length;o++)r[o].remove()}let i=this._document.createElement("div");i.classList.add(e),If()?i.setAttribute("platform","test"):this._platform.isBrowser||i.setAttribute("platform","server"),this._document.body.appendChild(i),this._containerElement=i}_loadStyles(){this._styleLoader.load(iE)}static \u0275fac=function(i){return new(i||t)};static \u0275prov=R({token:t,factory:t.\u0275fac})}return t})(),sh=class{_renderer;_ngZone;element;_cleanupClick;_cleanupTransitionEnd;_fallbackTimeout;constructor(n,e,i,r){this._renderer=e,this._ngZone=i,this.element=n.createElement("div"),this.element.classList.add("cdk-overlay-backdrop"),this._cleanupClick=e.listen(this.element,"click",r)}detach(){this._ngZone.runOutsideAngular(()=>{let n=this.element;clearTimeout(this._fallbackTimeout),this._cleanupTransitionEnd?.(),this._cleanupTransitionEnd=this._renderer.listen(n,"transitionend",this.dispose),this._fallbackTimeout=setTimeout(this.dispose,500),n.style.pointerEvents="none",n.classList.remove("cdk-overlay-backdrop-showing")})}dispose=()=>{clearTimeout(this._fallbackTimeout),this._cleanupClick?.(),this._cleanupTransitionEnd?.(),this._cleanupClick=this._cleanupTransitionEnd=this._fallbackTimeout=void 0,this.element.remove()}};function ch(t){return t&&t.nodeType===1}var oh=be([]),cd=class{_portalOutlet;_host;_pane;_config;_ngZone;_keyboardDispatcher;_document;_location;_outsideClickDispatcher;_animationsDisabled;_injector;_renderer;_backdropClick=new x;_attachments=new x;_detachments=new x;_positionStrategy;_scrollStrategy;_locationChanges;_backdropRef=null;_detachContentMutationObserver;_detachContentAfterRenderRef;_disposed=!1;_previousHostParent;_keydownEvents=new x;_outsidePointerEvents=new x;_afterNextRenderRef;constructor(n,e,i,r,o,a,s,c,l,d=!1,u,f){this._portalOutlet=n,this._host=e,this._pane=i,this._config=r,this._ngZone=o,this._keyboardDispatcher=a,this._document=s,this._location=c,this._outsideClickDispatcher=l,this._animationsDisabled=d,this._injector=u,this._renderer=f,r.scrollStrategy&&(this._scrollStrategy=r.scrollStrategy,this._scrollStrategy.attach(this)),this._positionStrategy=r.positionStrategy}get overlayElement(){return this._pane}get backdropElement(){return this._backdropRef?.element||null}get hostElement(){return this._host}get eventPredicate(){return this._config?.eventPredicate||null}attach(n){if(this._disposed)return null;this._attachHost();let e=this._portalOutlet.attach(n);if(this._positionStrategy?.attach(this),this._updateStackingOrder(),this._updateElementSize(),this._updateElementDirection(),Ce(()=>{oh.update(i=>i.includes(this)?i:[...i,this])}),this._scrollStrategy&&this._scrollStrategy.enable(),this._afterNextRenderRef?.destroy(),this._afterNextRenderRef=dt(()=>{this.hasAttached()&&this.updatePosition()},{injector:this._injector}),this._togglePointerEvents(!0),this._config.hasBackdrop&&this._attachBackdrop(),this._config.panelClass&&this._toggleClasses(this._pane,this._config.panelClass,!0),this._attachments.next(),this._completeDetachContent(),this._keyboardDispatcher.add(this),this._config.disposeOnNavigation===!0||this._config.disposeOnNavigation==="pop-state"){let i=this._location.subscribe(()=>this.dispose());this._locationChanges=()=>i.unsubscribe()}else this._config.disposeOnNavigation==="url-change"&&(this._locationChanges=this._location.onUrlChange(()=>this.dispose()));return this._outsideClickDispatcher.add(this),typeof e?.onDestroy=="function"&&e.onDestroy(()=>{this.hasAttached()&&this._ngZone.runOutsideAngular(()=>Promise.resolve().then(()=>this.detach()))}),e}detach(){if(!this.hasAttached())return;this.detachBackdrop(),this._togglePointerEvents(!1),this._positionStrategy&&this._positionStrategy.detach&&this._positionStrategy.detach(),this._scrollStrategy&&this._scrollStrategy.disable();let n=this._portalOutlet.detach();return this._detachments.next(),this._completeDetachContent(),this._keyboardDispatcher.remove(this),this._detachContentWhenEmpty(),this._locationChanges?.(),this._outsideClickDispatcher.remove(this),Ce(()=>{oh.update(e=>e.filter(i=>i!==this))}),n}dispose(){if(this._disposed)return;let n=this.hasAttached();this._positionStrategy&&this._positionStrategy.dispose(),this._disposeScrollStrategy(),this._backdropRef?.dispose(),this._locationChanges?.(),this._keyboardDispatcher.remove(this),this._portalOutlet.dispose(),this._attachments.complete(),this._backdropClick.complete(),this._keydownEvents.complete(),this._outsidePointerEvents.complete(),this._outsideClickDispatcher.remove(this),this._host?.remove(),this._afterNextRenderRef?.destroy(),this._previousHostParent=this._pane=this._host=this._backdropRef=null,n&&this._detachments.next(),this._detachments.complete(),this._completeDetachContent(),this._disposed=!0,Ce(()=>{oh.update(e=>e.filter(i=>i!==this))})}hasAttached(){return this._portalOutlet.hasAttached()}backdropClick(){return this._backdropClick}attachments(){return this._attachments}detachments(){return this._detachments}keydownEvents(){return this._keydownEvents}outsidePointerEvents(){return this._outsidePointerEvents}getConfig(){return this._config}updatePosition(){this._positionStrategy&&this._positionStrategy.apply()}updatePositionStrategy(n){n!==this._positionStrategy&&(this._positionStrategy&&this._positionStrategy.dispose(),this._positionStrategy=n,this.hasAttached()&&(n.attach(this),this.updatePosition()))}updateSize(n){this._config=E(E({},this._config),n),this._updateElementSize()}setDirection(n){this._config=te(E({},this._config),{direction:n}),this._updateElementDirection()}addPanelClass(n){this._pane&&this._toggleClasses(this._pane,n,!0)}removePanelClass(n){this._pane&&this._toggleClasses(this._pane,n,!1)}getDirection(){let n=this._config.direction;return n?typeof n=="string"?n:n.value:"ltr"}updateScrollStrategy(n){n!==this._scrollStrategy&&(this._disposeScrollStrategy(),this._scrollStrategy=n,this.hasAttached()&&(n.attach(this),n.enable()))}_updateElementDirection(){this._host.setAttribute("dir",this.getDirection())}_updateElementSize(){if(!this._pane)return;let n=this._pane.style;n.width=ke(this._config.width),n.height=ke(this._config.height),n.minWidth=ke(this._config.minWidth),n.minHeight=ke(this._config.minHeight),n.maxWidth=ke(this._config.maxWidth),n.maxHeight=ke(this._config.maxHeight)}_togglePointerEvents(n){this._pane.style.pointerEvents=n?"":"none"}_attachHost(){if(!this._host.parentElement){let n=this._config.usePopover?this._positionStrategy?.getPopoverInsertionPoint?.():null;ch(n)?n.after(this._host):n?.type==="parent"?n.element.appendChild(this._host):this._previousHostParent?.appendChild(this._host)}if(this._config.usePopover)try{this._host.showPopover()}catch{}}_attachBackdrop(){let n="cdk-overlay-backdrop-showing";this._backdropRef?.dispose(),this._backdropRef=new sh(this._document,this._renderer,this._ngZone,e=>{this._backdropClick.next(e)}),this._animationsDisabled&&this._backdropRef.element.classList.add("cdk-overlay-backdrop-noop-animation"),this._config.backdropClass&&this._toggleClasses(this._backdropRef.element,this._config.backdropClass,!0),this._config.usePopover?this._host.prepend(this._backdropRef.element):this._host.parentElement.insertBefore(this._backdropRef.element,this._host),!this._animationsDisabled&&typeof requestAnimationFrame<"u"?this._ngZone.runOutsideAngular(()=>{requestAnimationFrame(()=>this._backdropRef?.element.classList.add(n))}):this._backdropRef.element.classList.add(n)}_updateStackingOrder(){!this._config.usePopover&&this._host.nextSibling&&this._host.parentNode.appendChild(this._host)}detachBackdrop(){this._animationsDisabled?(this._backdropRef?.dispose(),this._backdropRef=null):this._backdropRef?.detach()}_toggleClasses(n,e,i){let r=zr(e||[]).filter(o=>!!o);r.length&&(i?n.classList.add(...r):n.classList.remove(...r))}_detachContentWhenEmpty(){let n=!1;try{this._detachContentAfterRenderRef=dt(()=>{n=!0,this._detachContent()},{injector:this._injector})}catch(e){if(n)throw e;this._detachContent()}globalThis.MutationObserver&&this._pane&&(this._detachContentMutationObserver||=new globalThis.MutationObserver(()=>{this._detachContent()}),this._detachContentMutationObserver.observe(this._pane,{childList:!0}))}_detachContent(){(!this._pane||!this._host||this._pane.children.length===0)&&(this._pane&&this._config.panelClass&&this._toggleClasses(this._pane,this._config.panelClass,!1),this._host&&this._host.parentElement&&(this._previousHostParent=this._host.parentElement,this._host.remove()),this._completeDetachContent())}_completeDetachContent(){this._detachContentAfterRenderRef?.destroy(),this._detachContentAfterRenderRef=void 0,this._detachContentMutationObserver?.disconnect()}_disposeScrollStrategy(){let n=this._scrollStrategy;n?.disable(),n?.detach?.()}},qx="cdk-overlay-connected-position-bounding-box",AR=/([A-Za-z%]+)$/;function md(t,n){return new ld(n,t.get(Qr),t.get(D),t.get(pe),t.get(rE))}var ld=class{_viewportRuler;_document;_platform;_overlayContainer;_overlayRef;_isInitialRender=!1;_lastBoundingBoxSize={width:0,height:0};_isPushed=!1;_canPush=!0;_growAfterOpen=!1;_hasFlexibleDimensions=!0;_positionLocked=!1;_originRect;_overlayRect;_viewportRect;_containerRect;_viewportMargin=0;_scrollables=[];_preferredPositions=[];_origin;_pane;_isDisposed=!1;_boundingBox=null;_lastPosition=null;_lastScrollVisibility=null;_positionChanges=new x;_resizeSubscription=ge.EMPTY;_offsetX=0;_offsetY=0;_transformOriginSelector;_appliedPanelClasses=[];_previousPushAmount=null;_popoverLocation="global";positionChanges=this._positionChanges;get positions(){return this._preferredPositions}constructor(n,e,i,r,o){this._viewportRuler=e,this._document=i,this._platform=r,this._overlayContainer=o,this.setOrigin(n)}attach(n){this._overlayRef&&this._overlayRef,this._validatePositions(),n.hostElement.classList.add(qx),this._overlayRef=n,this._boundingBox=n.hostElement,this._pane=n.overlayElement,this._isDisposed=!1,this._isInitialRender=!0,this._lastPosition=null,this._resizeSubscription.unsubscribe(),this._resizeSubscription=this._viewportRuler.change().subscribe(()=>{this._isInitialRender=!0,this.apply()})}apply(){if(this._isDisposed||!this._platform.isBrowser)return;if(!this._isInitialRender&&this._positionLocked&&this._lastPosition){this.reapplyLastPosition();return}this._clearPanelClasses(),this._resetOverlayElementStyles(),this._resetBoundingBoxStyles(),this._viewportRect=this._getNarrowedViewportRect(),this._originRect=this._getOriginRect(),this._overlayRect=this._pane.getBoundingClientRect(),this._containerRect=this._getContainerRect();let n=this._originRect,e=this._overlayRect,i=this._viewportRect,r=this._containerRect,o=[],a;for(let s of this._preferredPositions){let c=this._getOriginPoint(n,r,s),l=this._getOverlayPoint(c,e,s),d=this._getOverlayFit(l,e,i,s);if(d.isCompletelyWithinViewport){this._isPushed=!1,this._applyPosition(s,c);return}if(this._canFitWithFlexibleDimensions(d,l,i)){o.push({position:s,origin:c,overlayRect:e,boundingBoxRect:this._calculateBoundingBoxRect(c,s)});continue}(!a||a.overlayFit.visibleArea<d.visibleArea)&&(a={overlayFit:d,overlayPoint:l,originPoint:c,position:s,overlayRect:e})}if(o.length){let s=null,c=-1;for(let l of o){let d=l.boundingBoxRect.width*l.boundingBoxRect.height*(l.position.weight||1);d>c&&(c=d,s=l)}this._isPushed=!1,this._applyPosition(s.position,s.origin);return}if(this._canPush){this._isPushed=!0,this._applyPosition(a.position,a.originPoint);return}this._applyPosition(a.position,a.originPoint)}detach(){this._clearPanelClasses(),this._lastPosition=null,this._previousPushAmount=null,this._resizeSubscription.unsubscribe()}dispose(){this._isDisposed||(this._boundingBox&&Zi(this._boundingBox.style,{top:"",left:"",right:"",bottom:"",height:"",width:"",alignItems:"",justifyContent:""}),this._pane&&this._resetOverlayElementStyles(),this._overlayRef&&this._overlayRef.hostElement.classList.remove(qx),this.detach(),this._positionChanges.complete(),this._overlayRef=this._boundingBox=null,this._isDisposed=!0)}reapplyLastPosition(){if(this._isDisposed||!this._platform.isBrowser)return;let n=this._lastPosition;n?(this._originRect=this._getOriginRect(),this._overlayRect=this._pane.getBoundingClientRect(),this._viewportRect=this._getNarrowedViewportRect(),this._containerRect=this._getContainerRect(),this._applyPosition(n,this._getOriginPoint(this._originRect,this._containerRect,n))):this.apply()}withScrollableContainers(n){return this._scrollables=n,this}withPositions(n){return this._preferredPositions=n,n.indexOf(this._lastPosition)===-1&&(this._lastPosition=null),this._validatePositions(),this}withViewportMargin(n){return this._viewportMargin=n,this}withFlexibleDimensions(n=!0){return this._hasFlexibleDimensions=n,this}withGrowAfterOpen(n=!0){return this._growAfterOpen=n,this}withPush(n=!0){return this._canPush=n,this}withLockedPosition(n=!0){return this._positionLocked=n,this}setOrigin(n){return this._origin=n,this}withDefaultOffsetX(n){return this._offsetX=n,this}withDefaultOffsetY(n){return this._offsetY=n,this}withTransformOriginOn(n){return this._transformOriginSelector=n,this}withPopoverLocation(n){return this._popoverLocation=n,this}getPopoverInsertionPoint(){return this._popoverLocation==="global"?null:this._popoverLocation!=="inline"?this._popoverLocation:this._origin instanceof H?this._origin.nativeElement:ch(this._origin)?this._origin:null}_getOriginPoint(n,e,i){let r;if(i.originX=="center")r=n.left+n.width/2;else{let a=this._isRtl()?n.right:n.left,s=this._isRtl()?n.left:n.right;r=i.originX=="start"?a:s}e.left<0&&(r-=e.left);let o;return i.originY=="center"?o=n.top+n.height/2:o=i.originY=="top"?n.top:n.bottom,e.top<0&&(o-=e.top),{x:r,y:o}}_getOverlayPoint(n,e,i){let r;i.overlayX=="center"?r=-e.width/2:i.overlayX==="start"?r=this._isRtl()?-e.width:0:r=this._isRtl()?0:-e.width;let o;return i.overlayY=="center"?o=-e.height/2:o=i.overlayY=="top"?0:-e.height,{x:n.x+r,y:n.y+o}}_getOverlayFit(n,e,i,r){let o=Kx(e),{x:a,y:s}=n,c=this._getOffset(r,"x"),l=this._getOffset(r,"y");c&&(a+=c),l&&(s+=l);let d=0-a,u=a+o.width-i.width,f=0-s,p=s+o.height-i.height,h=this._subtractOverflows(o.width,d,u),y=this._subtractOverflows(o.height,f,p),b=h*y;return{visibleArea:b,isCompletelyWithinViewport:o.width*o.height===b,fitsInViewportVertically:y===o.height,fitsInViewportHorizontally:h==o.width}}_canFitWithFlexibleDimensions(n,e,i){if(this._hasFlexibleDimensions){let r=i.bottom-e.y,o=i.right-e.x,a=Yx(this._overlayRef.getConfig().minHeight),s=Yx(this._overlayRef.getConfig().minWidth),c=n.fitsInViewportVertically||a!=null&&a<=r,l=n.fitsInViewportHorizontally||s!=null&&s<=o;return c&&l}return!1}_pushOverlayOnScreen(n,e,i){if(this._previousPushAmount&&this._positionLocked)return{x:n.x+this._previousPushAmount.x,y:n.y+this._previousPushAmount.y};let r=Kx(e),o=this._viewportRect,a=Math.max(n.x+r.width-o.width,0),s=Math.max(n.y+r.height-o.height,0),c=Math.max(o.top-i.top-n.y,0),l=Math.max(o.left-i.left-n.x,0),d=0,u=0;return r.width<=o.width?d=l||-a:d=n.x<this._getViewportMarginStart()?o.left-i.left-n.x:0,r.height<=o.height?u=c||-s:u=n.y<this._getViewportMarginTop()?o.top-i.top-n.y:0,this._previousPushAmount={x:d,y:u},{x:n.x+d,y:n.y+u}}_applyPosition(n,e){if(this._setTransformOrigin(n),this._setOverlayElementStyles(e,n),this._setBoundingBoxStyles(e,n),n.panelClass&&this._addPanelClasses(n.panelClass),this._positionChanges.observers.length){let i=this._getScrollVisibility();if(n!==this._lastPosition||!this._lastScrollVisibility||!kR(this._lastScrollVisibility,i)){let r=new sd(n,i);this._positionChanges.next(r)}this._lastScrollVisibility=i}this._lastPosition=n,this._isInitialRender=!1}_setTransformOrigin(n){if(!this._transformOriginSelector)return;let e=this._boundingBox.querySelectorAll(this._transformOriginSelector),i,r=n.overlayY;n.overlayX==="center"?i="center":this._isRtl()?i=n.overlayX==="start"?"right":"left":i=n.overlayX==="start"?"left":"right";for(let o=0;o<e.length;o++)e[o].style.transformOrigin=`${i} ${r}`}_calculateBoundingBoxRect(n,e){let i=this._viewportRect,r=this._isRtl(),o,a,s;if(e.overlayY==="top")a=n.y,o=i.height-a+this._getViewportMarginBottom();else if(e.overlayY==="bottom")s=i.height-n.y+this._getViewportMarginTop()+this._getViewportMarginBottom(),o=i.height-s+this._getViewportMarginTop();else{let p=Math.min(i.bottom-n.y+i.top,n.y),h=this._lastBoundingBoxSize.height;o=p*2,a=n.y-p,o>h&&!this._isInitialRender&&!this._growAfterOpen&&(a=n.y-h/2)}let c=e.overlayX==="start"&&!r||e.overlayX==="end"&&r,l=e.overlayX==="end"&&!r||e.overlayX==="start"&&r,d,u,f;if(l)f=i.width-n.x+this._getViewportMarginStart()+this._getViewportMarginEnd(),d=n.x-this._getViewportMarginStart();else if(c)u=n.x,d=i.right-n.x-this._getViewportMarginEnd();else{let p=Math.min(i.right-n.x+i.left,n.x),h=this._lastBoundingBoxSize.width;d=p*2,u=n.x-p,d>h&&!this._isInitialRender&&!this._growAfterOpen&&(u=n.x-h/2)}return{top:a,left:u,bottom:s,right:f,width:d,height:o}}_setBoundingBoxStyles(n,e){let i=this._calculateBoundingBoxRect(n,e);!this._isInitialRender&&!this._growAfterOpen&&(i.height=Math.min(i.height,this._lastBoundingBoxSize.height),i.width=Math.min(i.width,this._lastBoundingBoxSize.width));let r={};if(this._hasExactPosition())r.top=r.left="0",r.bottom=r.right="auto",r.maxHeight=r.maxWidth="",r.width=r.height="100%";else{let o=this._overlayRef.getConfig().maxHeight,a=this._overlayRef.getConfig().maxWidth;r.width=ke(i.width),r.height=ke(i.height),r.top=ke(i.top)||"auto",r.bottom=ke(i.bottom)||"auto",r.left=ke(i.left)||"auto",r.right=ke(i.right)||"auto",e.overlayX==="center"?r.alignItems="center":r.alignItems=e.overlayX==="end"?"flex-end":"flex-start",e.overlayY==="center"?r.justifyContent="center":r.justifyContent=e.overlayY==="bottom"?"flex-end":"flex-start",o&&(r.maxHeight=ke(o)),a&&(r.maxWidth=ke(a))}this._lastBoundingBoxSize=i,Zi(this._boundingBox.style,r)}_resetBoundingBoxStyles(){Zi(this._boundingBox.style,{top:"0",left:"0",right:"0",bottom:"0",height:"",width:"",alignItems:"",justifyContent:""})}_resetOverlayElementStyles(){Zi(this._pane.style,{top:"",left:"",bottom:"",right:"",position:"",transform:""})}_setOverlayElementStyles(n,e){let i={},r=this._hasExactPosition(),o=this._hasFlexibleDimensions,a=this._overlayRef.getConfig();if(r){let d=this._viewportRuler.getViewportScrollPosition();Zi(i,this._getExactOverlayY(e,n,d)),Zi(i,this._getExactOverlayX(e,n,d))}else i.position="static";let s="",c=this._getOffset(e,"x"),l=this._getOffset(e,"y");c&&(s+=`translateX(${c}px) `),l&&(s+=`translateY(${l}px)`),i.transform=s.trim(),a.maxHeight&&(r?i.maxHeight=ke(a.maxHeight):o&&(i.maxHeight="")),a.maxWidth&&(r?i.maxWidth=ke(a.maxWidth):o&&(i.maxWidth="")),Zi(this._pane.style,i)}_getExactOverlayY(n,e,i){let r={top:"",bottom:""},o=this._getOverlayPoint(e,this._overlayRect,n);if(this._isPushed&&(o=this._pushOverlayOnScreen(o,this._overlayRect,i)),n.overlayY==="bottom"){let a=this._document.documentElement.clientHeight;r.bottom=`${a-(o.y+this._overlayRect.height)}px`}else r.top=ke(o.y);return r}_getExactOverlayX(n,e,i){let r={left:"",right:""},o=this._getOverlayPoint(e,this._overlayRect,n);this._isPushed&&(o=this._pushOverlayOnScreen(o,this._overlayRect,i));let a;if(this._isRtl()?a=n.overlayX==="end"?"left":"right":a=n.overlayX==="end"?"right":"left",a==="right"){let s=this._document.documentElement.clientWidth;r.right=`${s-(o.x+this._overlayRect.width)}px`}else r.left=ke(o.x);return r}_getScrollVisibility(){let n=this._getOriginRect(),e=this._pane.getBoundingClientRect(),i=this._scrollables.map(r=>r.getElementRef().nativeElement.getBoundingClientRect());return{isOriginClipped:Gx(n,i),isOriginOutsideView:ah(n,i),isOverlayClipped:Gx(e,i),isOverlayOutsideView:ah(e,i)}}_subtractOverflows(n,...e){return e.reduce((i,r)=>i-Math.max(r,0),n)}_getNarrowedViewportRect(){let n=this._document.documentElement.clientWidth,e=this._document.documentElement.clientHeight,i=this._viewportRuler.getViewportScrollPosition();return{top:i.top+this._getViewportMarginTop(),left:i.left+this._getViewportMarginStart(),right:i.left+n-this._getViewportMarginEnd(),bottom:i.top+e-this._getViewportMarginBottom(),width:n-this._getViewportMarginStart()-this._getViewportMarginEnd(),height:e-this._getViewportMarginTop()-this._getViewportMarginBottom()}}_isRtl(){return this._overlayRef.getDirection()==="rtl"}_hasExactPosition(){return!this._hasFlexibleDimensions||this._isPushed}_getOffset(n,e){return e==="x"?n.offsetX==null?this._offsetX:n.offsetX:n.offsetY==null?this._offsetY:n.offsetY}_validatePositions(){}_addPanelClasses(n){this._pane&&zr(n).forEach(e=>{e!==""&&this._appliedPanelClasses.indexOf(e)===-1&&(this._appliedPanelClasses.push(e),this._pane.classList.add(e))})}_clearPanelClasses(){this._pane&&(this._appliedPanelClasses.forEach(n=>{this._pane.classList.remove(n)}),this._appliedPanelClasses=[])}_getViewportMarginStart(){return typeof this._viewportMargin=="number"?this._viewportMargin:this._viewportMargin?.start??0}_getViewportMarginEnd(){return typeof this._viewportMargin=="number"?this._viewportMargin:this._viewportMargin?.end??0}_getViewportMarginTop(){return typeof this._viewportMargin=="number"?this._viewportMargin:this._viewportMargin?.top??0}_getViewportMarginBottom(){return typeof this._viewportMargin=="number"?this._viewportMargin:this._viewportMargin?.bottom??0}_getOriginRect(){let n=this._origin;if(n instanceof H)return n.nativeElement.getBoundingClientRect();if(n instanceof Element)return n.getBoundingClientRect();let e=n.width||0,i=n.height||0;return{top:n.y,bottom:n.y+i,left:n.x,right:n.x+e,height:i,width:e}}_getContainerRect(){let n=this._overlayRef.getConfig().usePopover&&this._popoverLocation!=="global",e=this._overlayContainer.getContainerElement();n&&(e.style.display="block");let i=e.getBoundingClientRect();return n&&(e.style.display=""),i}};function Zi(t,n){for(let e in n)Object.hasOwn(n,e)&&(t[e]=n[e]);return t}function Yx(t){if(typeof t!="number"&&t!=null){let[n,e]=t.split(AR);return!e||e==="px"?parseFloat(n):null}return t||null}function Kx(t){return{top:Math.floor(t.top),right:Math.floor(t.right),bottom:Math.floor(t.bottom),left:Math.floor(t.left),width:Math.floor(t.width),height:Math.floor(t.height)}}function kR(t,n){return t===n?!0:t.isOriginClipped===n.isOriginClipped&&t.isOriginOutsideView===n.isOriginOutsideView&&t.isOverlayClipped===n.isOverlayClipped&&t.isOverlayOutsideView===n.isOverlayOutsideView}var Zx="cdk-global-overlay-wrapper";function pd(t){return new dd}var dd=class{_overlayRef;_cssPosition="static";_topOffset="";_bottomOffset="";_alignItems="";_xPosition="";_xOffset="";_width="";_height="";_isDisposed=!1;attach(n){let e=n.getConfig();this._overlayRef=n,this._width&&!e.width&&n.updateSize({width:this._width}),this._height&&!e.height&&n.updateSize({height:this._height}),n.hostElement.classList.add(Zx),this._isDisposed=!1}top(n=""){return this._bottomOffset="",this._topOffset=n,this._alignItems="flex-start",this}left(n=""){return this._xOffset=n,this._xPosition="left",this}bottom(n=""){return this._topOffset="",this._bottomOffset=n,this._alignItems="flex-end",this}right(n=""){return this._xOffset=n,this._xPosition="right",this}start(n=""){return this._xOffset=n,this._xPosition="start",this}end(n=""){return this._xOffset=n,this._xPosition="end",this}width(n=""){return this._overlayRef?this._overlayRef.updateSize({width:n}):this._width=n,this}height(n=""){return this._overlayRef?this._overlayRef.updateSize({height:n}):this._height=n,this}centerHorizontally(n=""){return this.left(n),this._xPosition="center",this}centerVertically(n=""){return this.top(n),this._alignItems="center",this}apply(){if(!this._overlayRef||!this._overlayRef.hasAttached())return;let n=this._overlayRef.overlayElement.style,e=this._overlayRef.hostElement.style,i=this._overlayRef.getConfig(),{width:r,height:o,maxWidth:a,maxHeight:s}=i,c=(r==="100%"||r==="100vw")&&(!a||a==="100%"||a==="100vw"),l=(o==="100%"||o==="100vh")&&(!s||s==="100%"||s==="100vh"),d=this._xPosition,u=this._xOffset,f=this._overlayRef.getConfig().direction==="rtl",p="",h="",y="";c?y="flex-start":d==="center"?(y="center",f?h=u:p=u):f?d==="left"||d==="end"?(y="flex-end",p=u):(d==="right"||d==="start")&&(y="flex-start",h=u):d==="left"||d==="start"?(y="flex-start",p=u):(d==="right"||d==="end")&&(y="flex-end",h=u),n.position=this._cssPosition,n.marginLeft=c?"0":p,n.marginTop=l?"0":this._topOffset,n.marginBottom=this._bottomOffset,n.marginRight=c?"0":h,e.justifyContent=y,e.alignItems=l?"flex-start":this._alignItems}dispose(){if(this._isDisposed||!this._overlayRef)return;let n=this._overlayRef.overlayElement.style,e=this._overlayRef.hostElement,i=e.style;e.classList.remove(Zx),i.justifyContent=i.alignItems=n.marginTop=n.marginBottom=n.marginLeft=n.marginRight=n.position="",this._overlayRef=null,this._isDisposed=!0}},oE=(()=>{class t{_injector=m(B);global(){return pd()}flexibleConnectedTo(e){return md(this._injector,e)}static \u0275fac=function(i){return new(i||t)};static \u0275prov=R({token:t,factory:t.\u0275fac})}return t})(),aE=new g("OVERLAY_DEFAULT_CONFIG");function no(t,n){t.get(mt).load(iE);let e=t.get(rE),i=t.get(D),r=t.get(_t),o=t.get(qe),a=t.get(Pn),s=t.get(Ae,null,{optional:!0})||t.get(Pe).createRenderer(null,null),c=new to(n),l=t.get(aE,null,{optional:!0})?.usePopover??!0;c.direction=c.direction||a.value,!i.body||!("showPopover"in i.body)?c.usePopover=!1:c.usePopover=n?.usePopover??l;let d=i.createElement("div"),u=i.createElement("div");d.id=r.getId("cdk-overlay-"),d.classList.add("cdk-overlay-pane"),u.appendChild(d),c.usePopover&&(u.setAttribute("popover","manual"),u.classList.add("cdk-overlay-popover"));let f=c.usePopover?c.positionStrategy?.getPopoverInsertionPoint?.():null;return ch(f)?f.after(u):f?.type==="parent"?f.element.appendChild(u):e.getContainerElement().appendChild(u),new cd(new id(d,o,t),u,d,c,t.get(k),t.get(tE),i,t.get(ul),t.get(nE),n?.disableAnimations??t.get(Oo,null,{optional:!0})==="NoopAnimations",t.get(Oe),s)}var sE=(()=>{class t{scrollStrategies=m(Jx);_positionBuilder=m(oE);_injector=m(B);create(e){return no(this._injector,e)}position(){return this._positionBuilder}static \u0275fac=function(i){return new(i||t)};static \u0275prov=R({token:t,factory:t.\u0275fac})}return t})();var fd=(()=>{class t{static \u0275fac=function(i){return new(i||t)};static \u0275mod=X({type:t});static \u0275inj=K({providers:[sE],imports:[Re,rh,th,th]})}return t})();var RR=Math.pow(2,31)-1,Pa=class{_overlayRef;instance;containerInstance;_afterDismissed=new x;_afterOpened=new x;_onAction=new x;_durationTimeoutId;_dismissedByAction=!1;constructor(n,e){this._overlayRef=e,this.containerInstance=n,n._onExit.subscribe(()=>this._finishDismiss())}dismiss(){this._afterDismissed.closed||this.containerInstance.exit(),clearTimeout(this._durationTimeoutId)}dismissWithAction(){this._onAction.closed||(this._dismissedByAction=!0,this._onAction.next(),this._onAction.complete(),this.dismiss()),clearTimeout(this._durationTimeoutId)}closeWithAction(){this.dismissWithAction()}_dismissAfter(n){this._durationTimeoutId=setTimeout(()=>this.dismiss(),Math.min(n,RR))}_open(){this._afterOpened.closed||(this._afterOpened.next(),this._afterOpened.complete())}_finishDismiss(){this._overlayRef.dispose(),this._onAction.closed||this._onAction.complete(),this._afterDismissed.next({dismissedByAction:this._dismissedByAction}),this._afterDismissed.complete(),this._dismissedByAction=!1}afterDismissed(){return this._afterDismissed}afterOpened(){return this.containerInstance._onEnter}onAction(){return this._onAction}},cE=new g("MatSnackBarData"),io=class{politeness="polite";announcementMessage="";viewContainerRef;duration=0;panelClass;direction;data=null;horizontalPosition="center";verticalPosition="bottom"},OR=(()=>{class t{static \u0275fac=function(i){return new(i||t)};static \u0275dir=L({type:t,selectors:[["","matSnackBarLabel",""]],hostAttrs:[1,"mat-mdc-snack-bar-label","mdc-snackbar__label"]})}return t})(),FR=(()=>{class t{static \u0275fac=function(i){return new(i||t)};static \u0275dir=L({type:t,selectors:[["","matSnackBarActions",""]],hostAttrs:[1,"mat-mdc-snack-bar-actions","mdc-snackbar__actions"]})}return t})(),PR=(()=>{class t{static \u0275fac=function(i){return new(i||t)};static \u0275dir=L({type:t,selectors:[["","matSnackBarAction",""]],hostAttrs:[1,"mat-mdc-snack-bar-action","mdc-snackbar__action"]})}return t})(),LR=(()=>{class t{snackBarRef=m(Pa);data=m(cE);action(){this.snackBarRef.dismissWithAction()}get hasAction(){return!!this.data.action}static \u0275fac=function(i){return new(i||t)};static \u0275cmp=(function(){function e(i,r){if(i&1){let o=zi();w(0,"div",1)(1,"button",2),me("click",function(){Wn(o);let s=Me();return qn(s.action())}),z(2),C()()}if(i&2){let o=Me();A(2),gn(" ",o.data.action," ")}}return Q({type:t,selectors:[["simple-snack-bar"]],hostAttrs:[1,"mat-mdc-simple-snack-bar"],exportAs:["matSnackBar"],decls:3,vars:2,consts:[["matSnackBarLabel",""],["matSnackBarActions",""],["matButton","","matSnackBarAction","",3,"click"]],template:function(r,o){r&1&&(w(0,"div",0),z(1),C(),le(2,e,3,1,"div",1)),r&2&&(A(),gn(" ",o.data.message,`
`),A(),de(o.hasAction?2:-1))},dependencies:[Gr,OR,FR,PR],styles:[`.mat-mdc-simple-snack-bar {
  display: flex;
}
.mat-mdc-simple-snack-bar .mat-mdc-snack-bar-label {
  max-height: 50vh;
  overflow: auto;
}
`],encapsulation:2})})()}return t})(),lh="_mat-snack-bar-enter",dh="_mat-snack-bar-exit",VR=(()=>{class t extends eo{_ngZone=m(k);_elementRef=m(H);_changeDetectorRef=m(yt);_platform=m(pe);_animationsDisabled=wt();snackBarConfig=m(io);_document=m(D);_trackedModals=new Set;_enterFallback;_exitFallback;_injector=m(B);_announceDelay=150;_announceTimeoutId;_destroyed=!1;_portalOutlet;_onAnnounce=new x;_onExit=new x;_onEnter=new x;_animationState="void";_live;_label;_role;_liveElementId=m(_t).getId("mat-snack-bar-container-live-");constructor(){super();let e=this.snackBarConfig;e.politeness==="assertive"&&!e.announcementMessage?this._live="assertive":e.politeness==="off"?this._live="off":this._live="polite",this._platform.FIREFOX&&(this._live==="polite"&&(this._role="status"),this._live==="assertive"&&(this._role="alert"))}attachComponentPortal(e){this._assertNotAttached();let i=this._portalOutlet.attachComponentPortal(e);return this._afterPortalAttached(),i}attachTemplatePortal(e){this._assertNotAttached();let i=this._portalOutlet.attachTemplatePortal(e);return this._afterPortalAttached(),i}attachDomPortal=e=>{this._assertNotAttached();let i=this._portalOutlet.attachDomPortal(e);return this._afterPortalAttached(),i};onAnimationEnd(e){e===dh?this._completeExit():e===lh&&(clearTimeout(this._enterFallback),this._ngZone.run(()=>{this._onEnter.next(),this._onEnter.complete()}))}enter(){this._destroyed||(this._animationState="visible",this._changeDetectorRef.markForCheck(),this._changeDetectorRef.detectChanges(),this._screenReaderAnnounce(),this._animationsDisabled?dt(()=>{this._ngZone.run(()=>queueMicrotask(()=>this.onAnimationEnd(lh)))},{injector:this._injector}):(clearTimeout(this._enterFallback),this._enterFallback=setTimeout(()=>{this._elementRef.nativeElement.classList.add("mat-snack-bar-fallback-visible"),this.onAnimationEnd(lh)},200)))}exit(){return this._destroyed?et(void 0):(this._ngZone.run(()=>{this._animationState="hidden",this._changeDetectorRef.markForCheck(),this._elementRef.nativeElement.setAttribute("mat-exit",""),clearTimeout(this._announceTimeoutId),this._animationsDisabled?dt(()=>{this._ngZone.run(()=>queueMicrotask(()=>this.onAnimationEnd(dh)))},{injector:this._injector}):(clearTimeout(this._exitFallback),this._exitFallback=setTimeout(()=>this.onAnimationEnd(dh),200))}),this._onExit)}ngOnDestroy(){this._destroyed=!0,this._clearFromModals(),this._completeExit()}_completeExit(){clearTimeout(this._exitFallback),queueMicrotask(()=>{this._onExit.next(),this._onExit.complete()})}_afterPortalAttached(){let e=this._elementRef.nativeElement,i=this.snackBarConfig.panelClass;i&&(Array.isArray(i)?i.forEach(a=>e.classList.add(a)):e.classList.add(i)),this._exposeToModals();let r=this._label.nativeElement,o="mdc-snackbar__label";r.classList.toggle(o,!r.querySelector(`.${o}`))}_exposeToModals(){let e=this._liveElementId,i=this._document.querySelectorAll('body > .cdk-overlay-container [aria-modal="true"]');for(let r=0;r<i.length;r++){let o=i[r],a=o.getAttribute("aria-owns");this._trackedModals.add(o),a?a.indexOf(e)===-1&&o.setAttribute("aria-owns",a+" "+e):o.setAttribute("aria-owns",e)}}_clearFromModals(){this._trackedModals.forEach(e=>{let i=e.getAttribute("aria-owns");if(i){let r=i.replace(this._liveElementId,"").trim();r.length>0?e.setAttribute("aria-owns",r):e.removeAttribute("aria-owns")}}),this._trackedModals.clear()}_assertNotAttached(){this._portalOutlet.hasAttached()}_screenReaderAnnounce(){this._announceTimeoutId||this._ngZone.runOutsideAngular(()=>{this._announceTimeoutId=setTimeout(()=>{if(this._destroyed)return;let e=this._elementRef.nativeElement,i=e.querySelector("[aria-hidden]"),r=e.querySelector("[aria-live]");if(i&&r){let o=null;this._platform.isBrowser&&document.activeElement instanceof HTMLElement&&i.contains(document.activeElement)&&(o=document.activeElement),i.removeAttribute("aria-hidden"),r.appendChild(i),o?.focus(),this._onAnnounce.next(),this._onAnnounce.complete()}},this._announceDelay)})}static \u0275fac=function(i){return new(i||t)};static \u0275cmp=(function(){let e=["label"];function i(r,o){}return Q({type:t,selectors:[["mat-snack-bar-container"]],viewQuery:function(o,a){if(o&1&&Ut(ih,7)(e,7),o&2){let s;J(s=ee())&&(a._portalOutlet=s.first),J(s=ee())&&(a._label=s.first)}},hostAttrs:[1,"mdc-snackbar","mat-mdc-snack-bar-container"],hostVars:6,hostBindings:function(o,a){o&1&&me("animationend",function(c){return a.onAnimationEnd(c.animationName)})("animationcancel",function(c){return a.onAnimationEnd(c.animationName)}),o&2&&ae("mat-snack-bar-container-enter",a._animationState==="visible")("mat-snack-bar-container-exit",a._animationState==="hidden")("mat-snack-bar-container-animations-enabled",!a._animationsDisabled)},features:[Ie],decls:6,vars:3,consts:[["label",""],[1,"mdc-snackbar__surface","mat-mdc-snackbar-surface"],[1,"mat-mdc-snack-bar-label"],["aria-hidden","true"],["cdkPortalOutlet",""]],template:function(o,a){o&1&&(w(0,"div",1)(1,"div",2,0)(3,"div",3),ti(4,i,0,0,"ng-template",4),C(),Ke(5,"div"),C()()),o&2&&(A(5),we("aria-live",a._live)("role",a._role)("id",a._liveElementId))},dependencies:[ih],styles:[`@keyframes _mat-snack-bar-enter {
  from {
    transform: scale(0.8);
    opacity: 0;
  }
  to {
    transform: scale(1);
    opacity: 1;
  }
}
@keyframes _mat-snack-bar-exit {
  from {
    opacity: 1;
  }
  to {
    opacity: 0;
  }
}
.mat-mdc-snack-bar-container {
  display: flex;
  align-items: center;
  justify-content: center;
  box-sizing: border-box;
  -webkit-tap-highlight-color: rgba(0, 0, 0, 0);
  margin: 8px;
}
.mat-mdc-snack-bar-handset .mat-mdc-snack-bar-container {
  width: 100vw;
}

.mat-snack-bar-container-animations-enabled {
  opacity: 0;
}
.mat-snack-bar-container-animations-enabled.mat-snack-bar-fallback-visible {
  opacity: 1;
}
.mat-snack-bar-container-animations-enabled.mat-snack-bar-container-enter {
  animation: _mat-snack-bar-enter 150ms cubic-bezier(0, 0, 0.2, 1) forwards;
}
.mat-snack-bar-container-animations-enabled.mat-snack-bar-container-exit {
  animation: _mat-snack-bar-exit 75ms cubic-bezier(0.4, 0, 1, 1) forwards;
}

.mat-mdc-snackbar-surface {
  box-shadow: 0px 3px 5px -1px rgba(0, 0, 0, 0.2), 0px 6px 10px 0px rgba(0, 0, 0, 0.14), 0px 1px 18px 0px rgba(0, 0, 0, 0.12);
  display: flex;
  align-items: center;
  justify-content: flex-start;
  box-sizing: border-box;
  padding-left: 0;
  padding-right: 8px;
}
[dir=rtl] .mat-mdc-snackbar-surface {
  padding-right: 0;
  padding-left: 8px;
}
.mat-mdc-snack-bar-container .mat-mdc-snackbar-surface {
  min-width: 344px;
  max-width: 672px;
}
.mat-mdc-snack-bar-handset .mat-mdc-snackbar-surface {
  width: 100%;
  min-width: 0;
}
@media (forced-colors: active) {
  .mat-mdc-snackbar-surface {
    outline: solid 1px;
  }
}
.mat-mdc-snack-bar-container .mat-mdc-snackbar-surface {
  color: var(--%NS%mat-snack-bar-supporting-text-color, var(--%NS%mat-sys-inverse-on-surface));
  border-radius: var(--%NS%mat-snack-bar-container-shape, var(--%NS%mat-sys-corner-extra-small));
  background-color: var(--%NS%mat-snack-bar-container-color, var(--%NS%mat-sys-inverse-surface));
}

.mdc-snackbar__label {
  width: 100%;
  flex-grow: 1;
  box-sizing: border-box;
  margin: 0;
  padding: 14px 8px 14px 16px;
}
[dir=rtl] .mdc-snackbar__label {
  padding-left: 8px;
  padding-right: 16px;
}
.mat-mdc-snack-bar-container .mdc-snackbar__label {
  font-family: var(--%NS%mat-snack-bar-supporting-text-font, var(--%NS%mat-sys-body-medium-font));
  font-size: var(--%NS%mat-snack-bar-supporting-text-size, var(--%NS%mat-sys-body-medium-size));
  font-weight: var(--%NS%mat-snack-bar-supporting-text-weight, var(--%NS%mat-sys-body-medium-weight));
  line-height: var(--%NS%mat-snack-bar-supporting-text-line-height, var(--%NS%mat-sys-body-medium-line-height));
}

.mat-mdc-snack-bar-actions {
  display: flex;
  flex-shrink: 0;
  align-items: center;
  box-sizing: border-box;
}

.mat-mdc-snack-bar-handset,
.mat-mdc-snack-bar-container,
.mat-mdc-snack-bar-label {
  flex: 1 1 auto;
}

.mat-mdc-snack-bar-container .mat-mdc-button.mat-mdc-snack-bar-action:not(:disabled).mat-unthemed {
  color: var(--%NS%mat-snack-bar-button-color, var(--%NS%mat-sys-inverse-primary));
}
.mat-mdc-snack-bar-container .mat-mdc-button.mat-mdc-snack-bar-action:not(:disabled) {
  --%NS%mat-button-text-state-layer-color: currentColor;
  --%NS%mat-button-text-ripple-color: currentColor;
}
.mat-mdc-snack-bar-container .mat-mdc-button.mat-mdc-snack-bar-action:not(:disabled) .mat-ripple-element {
  opacity: 0.1;
}
`],encapsulation:2,changeDetection:1})})()}return t})(),jR=new g("mat-snack-bar-default-options",{providedIn:"root",factory:()=>new io}),lE=(()=>{class t{_live=m(xf);_injector=m(B);_breakpointObserver=m(ya);_parentSnackBar=m(t,{optional:!0,skipSelf:!0});_defaultConfig=m(jR);_animationsDisabled=wt();_snackBarRefAtThisLevel=null;simpleSnackBarComponent=LR;snackBarContainerComponent=VR;handsetCssClass="mat-mdc-snack-bar-handset";get _openedSnackBarRef(){let e=this._parentSnackBar;return e?e._openedSnackBarRef:this._snackBarRefAtThisLevel}set _openedSnackBarRef(e){this._parentSnackBar?this._parentSnackBar._openedSnackBarRef=e:this._snackBarRefAtThisLevel=e}openFromComponent(e,i){return this._attach(e,i)}openFromTemplate(e,i){return this._attach(e,i)}open(e,i="",r){let o=E(E({},this._defaultConfig),r);return o.data={message:e,action:i},o.announcementMessage===e&&(o.announcementMessage=void 0),this.openFromComponent(this.simpleSnackBarComponent,o)}dismiss(){this._openedSnackBarRef&&this._openedSnackBarRef.dismiss()}ngOnDestroy(){this._snackBarRefAtThisLevel&&this._snackBarRefAtThisLevel.dismiss()}_attachSnackBarContainer(e,i){let r=i&&i.viewContainerRef&&i.viewContainerRef.injector,o=B.create({parent:r||this._injector,providers:[{provide:io,useValue:i}]}),a=new si(this.snackBarContainerComponent,i.viewContainerRef,o),s=e.attach(a);return s.instance.snackBarConfig=i,s.instance}_attach(e,i){let r=E(E(E({},new io),this._defaultConfig),i),o=this._createOverlay(r),a=this._attachSnackBarContainer(o,r),s=new Pa(a,o);if(e instanceof nn){let c=new Jr(e,null,{$implicit:r.data,snackBarRef:s});s.instance=a.attachTemplatePortal(c)}else{let c=this._createInjector(r,s),l=new si(e,void 0,c),d=a.attachComponentPortal(l);s.instance=d.instance}return this._breakpointObserver.observe(DC.HandsetPortrait).pipe(ve(o.detachments())).subscribe(c=>{o.overlayElement.classList.toggle(this.handsetCssClass,c.matches)}),r.announcementMessage&&a._onAnnounce.subscribe(()=>{this._live.announce(r.announcementMessage,r.politeness)}),this._animateSnackBar(s,r),this._openedSnackBarRef=s,this._openedSnackBarRef}_animateSnackBar(e,i){e.afterDismissed().subscribe(()=>{this._openedSnackBarRef==e&&(this._openedSnackBarRef=null),i.announcementMessage&&this._live.clear()}),i.duration&&i.duration>0&&e.afterOpened().subscribe(()=>e._dismissAfter(i.duration)),this._openedSnackBarRef?(this._openedSnackBarRef.afterDismissed().subscribe(()=>{e.containerInstance.enter()}),this._openedSnackBarRef.dismiss()):e.containerInstance.enter()}_createOverlay(e){let i=new to;i.direction=e.direction;let r=pd(this._injector),o=e.direction==="rtl",a=e.horizontalPosition==="left"||e.horizontalPosition==="start"&&!o||e.horizontalPosition==="end"&&o,s=!a&&e.horizontalPosition!=="center";return a?r.left("0"):s?r.right("0"):r.centerHorizontally(),e.verticalPosition==="top"?r.top("0"):r.bottom("0"),i.positionStrategy=r,i.disableAnimations=this._animationsDisabled,no(this._injector,i)}_createInjector(e,i){let r=e&&e.viewContainerRef&&e.viewContainerRef.injector;return B.create({parent:r||this._injector,providers:[{provide:Pa,useValue:i},{provide:cE,useValue:e.data}]})}static \u0275fac=function(i){return new(i||t)};static \u0275prov=R({token:t,factory:t.\u0275fac})}return t})();var HR=20;var zR=new g("mat-tooltip-scroll-strategy",{providedIn:"root",factory:()=>{let t=m(B);return()=>ud(t,{scrollThrottle:HR})}}),UR=new g("mat-tooltip-default-options",{providedIn:"root",factory:()=>({showDelay:0,hideDelay:0,touchendHideDelay:1500})});var dE="tooltip-panel",$R={passive:!0},GR=8,WR=8,qR=24,YR=200,uh=(()=>{class t{_elementRef=m(H);_ngZone=m(k);_platform=m(pe);_ariaDescriber=m(xC);_focusMonitor=m(Wi);_dir=m(Pn);_injector=m(B);_viewContainerRef=m(Ht);_mediaMatcher=m(Ur);_document=m(D);_renderer=m(Ae);_animationsDisabled=wt();_defaultOptions=m(UR,{optional:!0});_overlayRef=null;_tooltipInstance=null;_overlayPanelClass;_portal;_position="below";_positionAtOrigin=!1;_disabled=!1;_tooltipClass;_viewInitialized=!1;_pointerExitEventsInitialized=!1;_tooltipComponent=uE;_viewportMargin=8;_currentPosition;_cssClassPrefix="mat-mdc";_ariaDescriptionPending=!1;_dirSubscribed=!1;get position(){return this._position}set position(e){e!==this._position&&(this._position=e,this._overlayRef&&(this._updatePosition(this._overlayRef),this._tooltipInstance?.show(0),this._overlayRef.updatePosition()))}get positionAtOrigin(){return this._positionAtOrigin}set positionAtOrigin(e){this._positionAtOrigin=Fn(e),this._detach(),this._overlayRef=null}get disabled(){return this._disabled}set disabled(e){let i=Fn(e);this._disabled!==i&&(this._disabled=i,i?this.hide(0):this._setupPointerEnterEventsIfNeeded(),this._syncAriaDescription(this.message))}get showDelay(){return this._showDelay}set showDelay(e){this._showDelay=Hr(e)}_showDelay;get hideDelay(){return this._hideDelay}set hideDelay(e){this._hideDelay=Hr(e),this._tooltipInstance&&(this._tooltipInstance._mouseLeaveHideDelay=this._hideDelay)}_hideDelay;touchGestures="auto";get message(){return this._message}set message(e){let i=this._message;this._message=e!=null?String(e).trim():"",!this._message&&this._isTooltipVisible()?this.hide(0):(this._setupPointerEnterEventsIfNeeded(),this._updateTooltipMessage()),this._syncAriaDescription(i)}_message="";get tooltipClass(){return this._tooltipClass}set tooltipClass(e){this._tooltipClass=e,this._tooltipInstance&&this._setTooltipClass(this._tooltipClass)}_eventCleanups=[];_touchstartTimeout=null;_destroyed=new x;_isDestroyed=!1;constructor(){let e=this._defaultOptions;e&&(this._showDelay=e.showDelay,this._hideDelay=e.hideDelay,e.position&&(this.position=e.position),e.positionAtOrigin&&(this.positionAtOrigin=e.positionAtOrigin),e.touchGestures&&(this.touchGestures=e.touchGestures),e.tooltipClass&&(this.tooltipClass=e.tooltipClass)),this._viewportMargin=GR}ngAfterViewInit(){this._viewInitialized=!0,this._setupPointerEnterEventsIfNeeded(),this._focusMonitor.monitor(this._elementRef).pipe(ve(this._destroyed)).subscribe(e=>{e?e==="keyboard"&&this._ngZone.run(()=>this.show()):this._ngZone.run(()=>this.hide(0))})}ngOnDestroy(){let e=this._elementRef.nativeElement;this._touchstartTimeout&&clearTimeout(this._touchstartTimeout),this._overlayRef&&(this._overlayRef.dispose(),this._tooltipInstance=null),this._eventCleanups.forEach(i=>i()),this._eventCleanups.length=0,this._destroyed.next(),this._destroyed.complete(),this._isDestroyed=!0,this._ariaDescriber.removeDescription(e,this.message,"tooltip"),this._focusMonitor.stopMonitoring(e)}show(e=this.showDelay,i){if(this.disabled||!this.message||this._isTooltipVisible()){this._tooltipInstance?._cancelPendingAnimations();return}let r=this._createOverlay(i);this._detach(),this._portal=this._portal||new si(this._tooltipComponent,this._viewContainerRef);let o=this._tooltipInstance=r.attach(this._portal).instance;o._triggerElement=this._elementRef.nativeElement,o._mouseLeaveHideDelay=this._hideDelay,o.afterHidden().pipe(ve(this._destroyed)).subscribe(()=>this._detach()),this._setTooltipClass(this._tooltipClass),this._updateTooltipMessage(),o.show(e)}hide(e=this.hideDelay){let i=this._tooltipInstance;i&&(i.isVisible()?i.hide(e):(i._cancelPendingAnimations(),this._detach()))}toggle(e){this._isTooltipVisible()?this.hide():this.show(void 0,e)}_isTooltipVisible(){return!!this._tooltipInstance&&this._tooltipInstance.isVisible()}_createOverlay(e){if(this._overlayRef){let a=this._overlayRef.getConfig().positionStrategy;if((!this.positionAtOrigin||!e)&&a._origin instanceof H)return this._overlayRef;this._detach()}let i=this._injector.get(Xr).getAncestorScrollContainers(this._elementRef),r=`${this._cssClassPrefix}-${dE}`,o=md(this._injector,this.positionAtOrigin?e||this._elementRef:this._elementRef).withTransformOriginOn(`.${this._cssClassPrefix}-tooltip`).withFlexibleDimensions(!1).withViewportMargin(this._viewportMargin).withScrollableContainers(i).withPopoverLocation("global");return o.positionChanges.pipe(ve(this._destroyed)).subscribe(a=>{this._updateCurrentPositionClass(a.connectionPair),this._tooltipInstance&&a.scrollableViewProperties.isOverlayClipped&&this._tooltipInstance.isVisible()&&this._ngZone.run(()=>this.hide(0))}),this._overlayRef=no(this._injector,{direction:this._dir,positionStrategy:o,panelClass:this._overlayPanelClass?[...this._overlayPanelClass,r]:r,scrollStrategy:this._injector.get(zR)(),disableAnimations:this._animationsDisabled,eventPredicate:this._overlayEventPredicate}),this._updatePosition(this._overlayRef),this._overlayRef.detachments().pipe(ve(this._destroyed)).subscribe(()=>this._detach()),this._overlayRef.outsidePointerEvents().pipe(ve(this._destroyed)).subscribe(()=>this._tooltipInstance?._handleBodyInteraction()),this._overlayRef.keydownEvents().pipe(ve(this._destroyed)).subscribe(a=>{a.preventDefault(),a.stopPropagation(),this._ngZone.run(()=>this.hide(0))}),this._defaultOptions?.disableTooltipInteractivity&&this._overlayRef.addPanelClass(`${this._cssClassPrefix}-tooltip-panel-non-interactive`),this._dirSubscribed||(this._dirSubscribed=!0,this._dir.change.pipe(ve(this._destroyed)).subscribe(()=>{this._overlayRef&&this._updatePosition(this._overlayRef)})),this._overlayRef}_detach(){this._overlayRef&&this._overlayRef.hasAttached()&&this._overlayRef.detach(),this._tooltipInstance=null}_updatePosition(e){let i=e.getConfig().positionStrategy,r=this._getOrigin(),o=this._getOverlayPosition();i.withPositions([this._addOffset(E(E({},r.main),o.main)),this._addOffset(E(E({},r.fallback),o.fallback))])}_addOffset(e){let i=WR,r=!this._dir||this._dir.value=="ltr";return e.originY==="top"?e.offsetY=-i:e.originY==="bottom"?e.offsetY=i:e.originX==="start"?e.offsetX=r?-i:i:e.originX==="end"&&(e.offsetX=r?i:-i),e}_getOrigin(){let e=!this._dir||this._dir.value=="ltr",i=this.position,r;i=="above"||i=="below"?r={originX:"center",originY:i=="above"?"top":"bottom"}:i=="before"||i=="left"&&e||i=="right"&&!e?r={originX:"start",originY:"center"}:(i=="after"||i=="right"&&e||i=="left"&&!e)&&(r={originX:"end",originY:"center"});let{x:o,y:a}=this._invertPosition(r.originX,r.originY);return{main:r,fallback:{originX:o,originY:a}}}_getOverlayPosition(){let e=!this._dir||this._dir.value=="ltr",i=this.position,r;i=="above"?r={overlayX:"center",overlayY:"bottom"}:i=="below"?r={overlayX:"center",overlayY:"top"}:i=="before"||i=="left"&&e||i=="right"&&!e?r={overlayX:"end",overlayY:"center"}:(i=="after"||i=="right"&&e||i=="left"&&!e)&&(r={overlayX:"start",overlayY:"center"});let{x:o,y:a}=this._invertPosition(r.overlayX,r.overlayY);return{main:r,fallback:{overlayX:o,overlayY:a}}}_updateTooltipMessage(){this._tooltipInstance&&(this._tooltipInstance.message=this.message,this._tooltipInstance._markForCheck(),dt(()=>{this._tooltipInstance&&this._overlayRef.updatePosition()},{injector:this._injector}))}_setTooltipClass(e){this._tooltipInstance&&(this._tooltipInstance.tooltipClass=e instanceof Set?Array.from(e):e,this._tooltipInstance._markForCheck())}_invertPosition(e,i){return this.position==="above"||this.position==="below"?i==="top"?i="bottom":i==="bottom"&&(i="top"):e==="end"?e="start":e==="start"&&(e="end"),{x:e,y:i}}_updateCurrentPositionClass(e){let{overlayY:i,originX:r,originY:o}=e,a;if(i==="center"?this._dir&&this._dir.value==="rtl"?a=r==="end"?"left":"right":a=r==="start"?"left":"right":a=i==="bottom"&&o==="top"?"above":"below",a!==this._currentPosition){let s=this._overlayRef;if(s){let c=`${this._cssClassPrefix}-${dE}-`;s.removePanelClass(c+this._currentPosition),s.addPanelClass(c+a)}this._currentPosition=a}}_setupPointerEnterEventsIfNeeded(){this._disabled||!this.message||!this._viewInitialized||this._eventCleanups.length||(this._isTouchPlatform()?this.touchGestures!=="off"&&(this._disableNativeGesturesIfNecessary(),this._addListener("touchstart",e=>{let i=e.targetTouches?.[0],r=i?{x:i.clientX,y:i.clientY}:void 0;this._setupPointerExitEventsIfNeeded(),this._touchstartTimeout&&clearTimeout(this._touchstartTimeout);let o=500;this._touchstartTimeout=setTimeout(()=>{this._touchstartTimeout=null,this.show(void 0,r)},this._defaultOptions?.touchLongPressShowDelay??o)})):this._addListener("mouseenter",e=>{this._setupPointerExitEventsIfNeeded();let i;e.x!==void 0&&e.y!==void 0&&(i=e),this.show(void 0,i)}))}_setupPointerExitEventsIfNeeded(){if(!this._pointerExitEventsInitialized){if(this._pointerExitEventsInitialized=!0,!this._isTouchPlatform())this._addListener("mouseleave",e=>{let i=e.relatedTarget;(!i||!this._overlayRef?.overlayElement.contains(i))&&this.hide()}),this._addListener("wheel",e=>{if(this._isTooltipVisible()){let i=this._document.elementFromPoint(e.clientX,e.clientY),r=this._elementRef.nativeElement;i!==r&&!r.contains(i)&&this.hide()}});else if(this.touchGestures!=="off"){this._disableNativeGesturesIfNecessary();let e=()=>{this._touchstartTimeout&&clearTimeout(this._touchstartTimeout),this.hide(this._defaultOptions?.touchendHideDelay)};this._addListener("touchend",e),this._addListener("touchcancel",e)}}}_addListener(e,i){this._eventCleanups.push(this._renderer.listen(this._elementRef.nativeElement,e,i,$R))}_isTouchPlatform(){let e=this._defaultOptions?.detectHoverCapability;return typeof e=="function"?!e():this._platform.IOS||this._platform.ANDROID?!0:this._platform.isBrowser?!!e&&this._mediaMatcher.matchMedia("(any-hover: none)").matches:!1}_disableNativeGesturesIfNecessary(){let e=this.touchGestures;if(e!=="off"){let i=this._elementRef.nativeElement,r=i.style;(e==="on"||i.nodeName!=="INPUT"&&i.nodeName!=="TEXTAREA")&&(r.userSelect=r.msUserSelect=r.webkitUserSelect=r.MozUserSelect="none"),(e==="on"||!i.draggable)&&(r.webkitUserDrag="none"),r.touchAction="none",r.webkitTapHighlightColor="transparent"}}_syncAriaDescription(e){this._ariaDescriptionPending||(this._ariaDescriptionPending=!0,this._ariaDescriber.removeDescription(this._elementRef.nativeElement,e,"tooltip"),this._isDestroyed||dt({write:()=>{this._ariaDescriptionPending=!1,this.message&&!this.disabled&&this._ariaDescriber.describe(this._elementRef.nativeElement,this.message,"tooltip")}},{injector:this._injector}))}_overlayEventPredicate=e=>e.type==="keydown"?this._isTooltipVisible()&&e.keyCode===27&&!Sl(e):!0;static \u0275fac=function(i){return new(i||t)};static \u0275dir=L({type:t,selectors:[["","matTooltip",""]],hostAttrs:[1,"mat-mdc-tooltip-trigger"],hostVars:2,hostBindings:function(i,r){i&2&&ae("mat-mdc-tooltip-disabled",r.disabled)},inputs:{position:[0,"matTooltipPosition","position"],positionAtOrigin:[0,"matTooltipPositionAtOrigin","positionAtOrigin"],disabled:[0,"matTooltipDisabled","disabled"],showDelay:[0,"matTooltipShowDelay","showDelay"],hideDelay:[0,"matTooltipHideDelay","hideDelay"],touchGestures:[0,"matTooltipTouchGestures","touchGestures"],message:[0,"matTooltip","message"],tooltipClass:[0,"matTooltipClass","tooltipClass"]},exportAs:["matTooltip"]})}return t})(),uE=(()=>{class t{_changeDetectorRef=m(yt);_elementRef=m(H);_isMultiline=!1;message;tooltipClass;_showTimeoutId;_hideTimeoutId;_triggerElement;_mouseLeaveHideDelay;_animationsDisabled=wt();_tooltip;_closeOnInteraction=!1;_isVisible=!1;_onHide=new x;_showAnimation="mat-mdc-tooltip-show";_hideAnimation="mat-mdc-tooltip-hide";show(e){this._hideTimeoutId!=null&&clearTimeout(this._hideTimeoutId),this._showTimeoutId=setTimeout(()=>{this._toggleVisibility(!0),this._showTimeoutId=void 0},e)}hide(e){this._showTimeoutId!=null&&clearTimeout(this._showTimeoutId),this._hideTimeoutId=setTimeout(()=>{this._toggleVisibility(!1),this._hideTimeoutId=void 0},e)}afterHidden(){return this._onHide}isVisible(){return this._isVisible}ngOnDestroy(){this._cancelPendingAnimations(),this._onHide.complete(),this._triggerElement=null}_handleBodyInteraction(){this._closeOnInteraction&&this.hide(0)}_markForCheck(){this._changeDetectorRef.markForCheck()}_handleMouseLeave({relatedTarget:e}){(!e||!this._triggerElement.contains(e))&&(this.isVisible()?this.hide(this._mouseLeaveHideDelay):this._finalizeAnimation(!1))}_onShow(){this._isMultiline=this._isTooltipMultiline(),this._markForCheck()}_isTooltipMultiline(){let e=this._elementRef.nativeElement.getBoundingClientRect();return e.height>qR&&e.width>=YR}_handleAnimationEnd({animationName:e}){(e===this._showAnimation||e===this._hideAnimation)&&this._finalizeAnimation(e===this._showAnimation)}_cancelPendingAnimations(){this._showTimeoutId!=null&&clearTimeout(this._showTimeoutId),this._hideTimeoutId!=null&&clearTimeout(this._hideTimeoutId),this._showTimeoutId=this._hideTimeoutId=void 0}_finalizeAnimation(e){e?this._closeOnInteraction=!0:this.isVisible()||this._onHide.next()}_toggleVisibility(e){let i=this._tooltip.nativeElement,r=this._showAnimation,o=this._hideAnimation;if(i.classList.remove(e?o:r),i.classList.add(e?r:o),this._isVisible!==e&&(this._isVisible=e,this._changeDetectorRef.markForCheck()),e&&!this._animationsDisabled&&typeof getComputedStyle=="function"){let a=getComputedStyle(i);(a.getPropertyValue("animation-duration")==="0s"||a.getPropertyValue("animation-name")==="none")&&(this._animationsDisabled=!0)}e&&this._onShow(),this._animationsDisabled&&(i.classList.add("_mat-animation-noopable"),this._finalizeAnimation(e))}static \u0275fac=function(i){return new(i||t)};static \u0275cmp=(function(){let e=["tooltip"];return Q({type:t,selectors:[["mat-tooltip-component"]],viewQuery:function(r,o){if(r&1&&Ut(e,7),r&2){let a;J(a=ee())&&(o._tooltip=a.first)}},hostAttrs:["aria-hidden","true"],hostBindings:function(r,o){r&1&&me("mouseleave",function(s){return o._handleMouseLeave(s)})},decls:4,vars:5,consts:[["tooltip",""],[1,"mdc-tooltip","mat-mdc-tooltip",3,"animationend"],[1,"mat-mdc-tooltip-surface","mdc-tooltip__surface"]],template:function(r,o){r&1&&(Ze(0,"div",1,0),Wc("animationend",function(s){return o._handleAnimationEnd(s)}),Ze(2,"div",2),z(3),nt()()),r&2&&(Rn(o.tooltipClass),ae("mdc-tooltip--multiline",o._isMultiline),A(3),ut(o.message))},styles:[`.mat-mdc-tooltip {
  position: relative;
  transform: scale(0);
  display: inline-flex;
}
.mat-mdc-tooltip::before {
  content: "";
  top: 0;
  right: 0;
  bottom: 0;
  left: 0;
  z-index: -1;
  position: absolute;
}
.mat-mdc-tooltip-panel-below .mat-mdc-tooltip::before {
  top: -8px;
}
.mat-mdc-tooltip-panel-above .mat-mdc-tooltip::before {
  bottom: -8px;
}
.mat-mdc-tooltip-panel-right .mat-mdc-tooltip::before {
  left: -8px;
}
.mat-mdc-tooltip-panel-left .mat-mdc-tooltip::before {
  right: -8px;
}
.mat-mdc-tooltip._mat-animation-noopable {
  animation: none;
  transform: scale(1);
}

.mat-mdc-tooltip-surface {
  word-break: normal;
  overflow-wrap: anywhere;
  padding: 4px 8px;
  min-width: 40px;
  max-width: 200px;
  min-height: 24px;
  max-height: 40vh;
  box-sizing: border-box;
  overflow: hidden;
  text-align: center;
  will-change: transform, opacity;
  background-color: var(--%NS%mat-tooltip-container-color, var(--%NS%mat-sys-inverse-surface));
  color: var(--%NS%mat-tooltip-supporting-text-color, var(--%NS%mat-sys-inverse-on-surface));
  border-radius: var(--%NS%mat-tooltip-container-shape, var(--%NS%mat-sys-corner-extra-small));
  font-family: var(--%NS%mat-tooltip-supporting-text-font, var(--%NS%mat-sys-body-small-font));
  font-size: var(--%NS%mat-tooltip-supporting-text-size, var(--%NS%mat-sys-body-small-size));
  font-weight: var(--%NS%mat-tooltip-supporting-text-weight, var(--%NS%mat-sys-body-small-weight));
  line-height: var(--%NS%mat-tooltip-supporting-text-line-height, var(--%NS%mat-sys-body-small-line-height));
  letter-spacing: var(--%NS%mat-tooltip-supporting-text-tracking, var(--%NS%mat-sys-body-small-tracking));
}
.mat-mdc-tooltip-surface::before {
  position: absolute;
  box-sizing: border-box;
  width: 100%;
  height: 100%;
  top: 0;
  left: 0;
  border: 1px solid transparent;
  border-radius: inherit;
  content: "";
  pointer-events: none;
}
.mdc-tooltip--multiline .mat-mdc-tooltip-surface {
  text-align: left;
}
[dir=rtl] .mdc-tooltip--multiline .mat-mdc-tooltip-surface {
  text-align: right;
}

.mat-mdc-tooltip-panel {
  line-height: normal;
}
.mat-mdc-tooltip-panel.mat-mdc-tooltip-panel-non-interactive {
  pointer-events: none;
}

@keyframes mat-mdc-tooltip-show {
  0% {
    opacity: 0;
    transform: scale(0.8);
  }
  100% {
    opacity: 1;
    transform: scale(1);
  }
}
@keyframes mat-mdc-tooltip-hide {
  0% {
    opacity: 1;
    transform: scale(1);
  }
  100% {
    opacity: 0;
    transform: scale(0.8);
  }
}
.mat-mdc-tooltip-show {
  animation: mat-mdc-tooltip-show 150ms cubic-bezier(0, 0, 0.2, 1) forwards;
}

.mat-mdc-tooltip-hide {
  animation: mat-mdc-tooltip-hide 75ms cubic-bezier(0.4, 0, 1, 1) forwards;
}
`],encapsulation:2})})()}return t})();var mE=(()=>{class t{static \u0275fac=function(i){return new(i||t)};static \u0275mod=X({type:t});static \u0275inj=K({imports:[Ef,fd,Re,Ra]})}return t})();function ZR(t,n){if(t&1&&Ke(0,"img",2),t&2){let e=Me();Ye("src",e.file().path)("alt","")}}function XR(t,n){if(t&1&&(w(0,"mat-icon"),z(1),C()),t&2){let e=Me();A(),ut(e.file().icon)}}var hd=class t{file=na.required();copyLink=vw();static \u0275fac=function(e){return new(e||t)};static \u0275cmp=Q({type:t,selectors:[["app-document-card"]],inputs:{file:[1,"file"]},outputs:{copyLink:"copyLink"},decls:21,vars:9,consts:[["appearance","outlined",1,"file-card"],["aria-hidden","true",1,"file-card__badge"],[1,"file-card__preview",3,"src","alt"],[1,"file-card__body"],[1,"file-card__name"],[1,"file-card__description"],[1,"file-card__path"],[1,"file-card__actions"],["matIconButton","","type","button","matTooltip","Copiar link",3,"click"],["matButton","filled",3,"href","download"]],template:function(e,i){e&1&&(w(0,"mat-card",0)(1,"div",1),le(2,ZR,1,2,"img",2)(3,XR,2,1,"mat-icon"),w(4,"span"),z(5),C()(),w(6,"div",3)(7,"h2",4),z(8),C(),w(9,"p",5),z(10),C(),w(11,"code",6),z(12),C()(),w(13,"div",7)(14,"button",8),me("click",function(){return i.copyLink.emit(i.file())}),w(15,"mat-icon"),z(16,"link"),C()(),w(17,"a",9)(18,"mat-icon"),z(19,"download"),C(),z(20," Baixar "),C()()()),e&2&&(we("data-category",i.file().category),A(2),de(i.file().extension==="PNG"?2:3),A(3),ut(i.file().extension),A(3),ut(i.file().name),A(2),ut(i.file().description),A(2),ut(i.file().path),A(2),we("aria-label","Copiar link de "+i.file().name),A(3),Ye("href",i.file().path,ip)("download",i.file().name))},dependencies:[xa,Gr,Ca,Fl,Ol,nd,td,mE,uh],styles:["[_nghost-%COMP%]{display:block}.file-card[_ngcontent-%COMP%]{--%NS%file-accent: #38bdf8;--%NS%file-accent-soft: color-mix(in srgb, var(--%NS%file-accent) 16%, transparent);display:grid;grid-template-columns:auto minmax(0,1fr) auto;align-items:center;gap:1.15rem;padding:1.15rem;border-color:color-mix(in srgb,var(--%NS%mat-sys-outline) 55%,transparent);background:linear-gradient(120deg,var(--%NS%file-accent-soft),transparent 42%),var(--%NS%mat-sys-surface-container-low);transition:border-color .16s ease,transform .16s ease,box-shadow .16s ease}.file-card[_ngcontent-%COMP%]:hover{border-color:color-mix(in srgb,var(--%NS%file-accent) 65%,var(--%NS%mat-sys-outline));box-shadow:0 18px 40px color-mix(in srgb,#000 22%,transparent);transform:translateY(-2px)}.file-card[data-category=word][_ngcontent-%COMP%]{--%NS%file-accent: #60a5fa}.file-card[data-category=excel][_ngcontent-%COMP%]{--%NS%file-accent: #4ade80}.file-card[data-category=powerpoint][_ngcontent-%COMP%]{--%NS%file-accent: #fb923c}.file-card[data-category=outros][_ngcontent-%COMP%]{--%NS%file-accent: #c084fc}.file-card__badge[_ngcontent-%COMP%]{display:flex;flex-direction:column;align-items:center;justify-content:center;gap:.15rem;width:4.25rem;height:4.25rem;border:1px solid color-mix(in srgb,var(--%NS%file-accent) 45%,transparent);border-radius:1rem;background:var(--%NS%file-accent-soft);color:var(--%NS%file-accent);font-size:.68rem;font-weight:700;letter-spacing:.08em}.file-card__badge[_ngcontent-%COMP%]   mat-icon[_ngcontent-%COMP%]{width:1.6rem;height:1.6rem;font-size:1.6rem}.file-card__preview[_ngcontent-%COMP%]{width:2.75rem;height:2.75rem;object-fit:contain}.file-card__body[_ngcontent-%COMP%]{min-width:0}.file-card__name[_ngcontent-%COMP%]{margin:0;font-size:1.02rem;font-weight:650;line-height:1.35;overflow-wrap:anywhere}.file-card__description[_ngcontent-%COMP%]{margin:.2rem 0 .45rem;color:var(--%NS%mat-sys-on-surface-variant);font-size:.875rem;line-height:1.45}.file-card__path[_ngcontent-%COMP%]{display:inline-block;padding:.18rem .45rem;border-radius:.375rem;background:color-mix(in srgb,var(--%NS%mat-sys-surface-container-highest) 75%,transparent);color:var(--%NS%mat-sys-on-surface-variant);font-family:Roboto Mono,ui-monospace,SFMono-Regular,Menlo,monospace;font-size:.72rem;overflow-wrap:anywhere}.file-card__actions[_ngcontent-%COMP%]{display:flex;align-items:center;gap:.4rem}@media(max-width:640px){.file-card[_ngcontent-%COMP%]{grid-template-columns:auto minmax(0,1fr);gap:.9rem}.file-card__actions[_ngcontent-%COMP%]{grid-column:1/-1;justify-content:flex-end;border-top:1px solid color-mix(in srgb,var(--%NS%mat-sys-outline) 35%,transparent);padding-top:.85rem}}"]})};var mh=[{id:"all",label:"Todos"},{id:"word",label:"Word"},{id:"excel",label:"Excel"},{id:"powerpoint",label:"PowerPoint"},{id:"outros",label:"Outros"}];function Vn(t,n,e,i){return{name:t,extension:t.split(".").pop()?.toUpperCase()??"",description:n,category:e,icon:i,path:`docs/${t}`}}var La=[Vn("Aprt1.potx","Modelo de apresenta\xE7\xE3o em PowerPoint","powerpoint","slideshow"),Vn("Aprt1.pptx","Apresenta\xE7\xE3o pronta em PowerPoint","powerpoint","slideshow"),Vn("Configurar-Lider.reg","Arquivo de registro para configura\xE7\xE3o do L\xEDder","outros","settings"),Vn("Doc1.docx","Documento de texto em Word","word","description"),Vn("Doc1.dotx","Modelo de documento em Word","word","description"),Vn("Exc1.xlsx","Planilha em Excel","excel","table_chart"),Vn("Exc1.xltx","Modelo de planilha em Excel","excel","table_chart"),Vn("RELAT\xD3RIO_DEPESAS_VERNET.xls","Relat\xF3rio de despesas em Excel","excel","table_chart"),Vn("logo-qw.png","Logo da empresa","outros","image")];var QR=(t,n)=>n.id,JR=(t,n)=>n.path;function eO(t,n){if(t&1){let e=zi();w(0,"button",22),me("click",function(){Wn(e);let r=Me();return qn(r.clearSearch())}),w(1,"mat-icon"),z(2,"close"),C()()}}function tO(t,n){if(t&1&&(w(0,"mat-chip-option",14),z(1),w(2,"span",23),z(3),C()()),t&2){let e=n.$implicit,i=Me();Ye("value",e.id),A(),gn(" ",e.label," "),A(2),ut(i.countFor(e.id))}}function nO(t,n){if(t&1){let e=zi();w(0,"app-document-card",25),me("copyLink",function(r){Wn(e);let o=Me(2);return qn(o.copyLink(r))}),C()}if(t&2){let e=n.$implicit;Ye("file",e)}}function iO(t,n){if(t&1&&(w(0,"div",19),$c(1,nO,1,1,"app-document-card",24,JR),C()),t&2){let e=Me();A(),Gc(e.filteredFiles())}}function rO(t,n){if(t&1){let e=zi();w(0,"mat-card",20)(1,"mat-icon",7),z(2,"search_off"),C(),w(3,"h2"),z(4,"Nenhum arquivo encontrado"),C(),w(5,"p"),z(6,"Ajuste a busca ou selecione outra categoria."),C(),w(7,"button",26),me("click",function(){Wn(e);let r=Me();return qn(r.clearFilters())}),z(8,"Limpar filtros"),C()()}}var gd=class t{clipboard=m(nC);document=m(D);snackBar=m(lE);angularVersion=As.major;categories=mh;totalFiles=La.length;query=be("");category=be("all");filteredFiles=Je(()=>{let n=this.query().trim().toLocaleLowerCase("pt-BR"),e=this.category();return La.filter(i=>{let r=e==="all"||i.category===e,o=`${i.name} ${i.extension} ${i.description}`.toLocaleLowerCase("pt-BR");return r&&(n.length===0||o.includes(n))})});activeCategoryLabel=Je(()=>{let n=mh.find(e=>e.id===this.category());return n?.id==="all"?"Todos os arquivos":`Arquivos de ${n?.label}`});constructor(){m(ed).setDefaultFontSetClass("material-symbols-outlined")}updateQuery(n){this.query.set(n.target.value)}clearSearch(){this.query.set("")}selectCategory(n){this.category.set(n.value??"all")}countFor(n){return n==="all"?La.length:La.filter(e=>e.category===n).length}clearFilters(){this.query.set(""),this.category.set("all")}copyLink(n){let e=new URL(n.path,this.document.baseURI).href,i=this.clipboard.copy(e);this.snackBar.open(i?"Link copiado para a \xE1rea de transfer\xEAncia.":"N\xE3o foi poss\xEDvel copiar o link.","Fechar",{duration:3e3,horizontalPosition:"center",verticalPosition:"bottom"})}static \u0275fac=function(e){return new(e||t)};static \u0275cmp=Q({type:t,selectors:[["app-root"]],decls:50,vars:9,consts:[["href","#arquivos",1,"skip-link"],[1,"page"],[1,"hero"],["aria-hidden","true",1,"hero__icon"],[1,"hero__eyebrow"],[1,"hero__subtitle"],[1,"hero__meta"],["aria-hidden","true"],["aria-label","Busca e filtros",1,"toolbar"],["appearance","outline","subscriptSizing","dynamic",1,"search"],["matPrefix","","aria-hidden","true"],["matInput","","type","search","placeholder","Nome, tipo ou descri\xE7\xE3o",3,"input","value"],["matIconButton","","matSuffix","","type","button","aria-label","Limpar busca"],["aria-label","Filtrar por tipo de arquivo",1,"filters",3,"change","value"],[3,"value"],["id","arquivos","aria-labelledby","files-title",1,"files"],[1,"files__header"],["id","files-title"],["aria-live","polite",1,"files__count"],[1,"files__grid"],["appearance","outlined",1,"empty-state"],[1,"footer"],["matIconButton","","matSuffix","","type","button","aria-label","Limpar busca",3,"click"],[1,"filters__count"],[3,"file"],[3,"copyLink","file"],["matButton","outlined","type","button",3,"click"]],template:function(e,i){e&1&&(w(0,"a",0),z(1,"Pular para os arquivos"),C(),w(2,"main",1)(3,"header",2)(4,"div",3)(5,"mat-icon"),z(6,"folder_open"),C()(),w(7,"p",4),z(8,"Reposit\xF3rio de documentos"),C(),w(9,"h1"),z(10,"Documentos e Templates"),C(),w(11,"p",5),z(12," Modelos e arquivos prontos para Word, Excel, PowerPoint e configura\xE7\xE3o. Baixe ou copie o link direto de cada documento. "),C(),w(13,"div",6)(14,"span")(15,"mat-icon",7),z(16,"inventory_2"),C(),z(17),C(),w(18,"span")(19,"mat-icon",7),z(20,"cloud_download"),C(),z(21," Download direto "),C(),w(22,"span")(23,"mat-icon",7),z(24,"public"),C(),z(25," GitHub Pages "),C()()(),w(26,"section",8)(27,"mat-form-field",9)(28,"mat-label"),z(29,"Buscar arquivo"),C(),w(30,"mat-icon",10),z(31,"search"),C(),w(32,"input",11),me("input",function(o){return i.updateQuery(o)}),C(),le(33,eO,3,0,"button",12),C(),w(34,"mat-chip-listbox",13),me("change",function(o){return i.selectCategory(o)}),$c(35,tO,4,3,"mat-chip-option",14,QR),C()(),w(37,"section",15)(38,"div",16)(39,"h2",17),z(40),C(),w(41,"span",18),z(42),C()(),le(43,iO,3,0,"div",19)(44,rO,9,0,"mat-card",20),C(),w(45,"footer",21)(46,"mat-icon",7),z(47,"bolt"),C(),w(48,"span"),z(49),C()()()),e&2&&(A(17),gn(" ",i.totalFiles," arquivos "),A(15),Ye("value",i.query()),A(),de(i.query()?33:-1),A(),Ye("value",i.category()),A(),Gc(i.categories),A(5),ut(i.activeCategoryLabel()),A(2),Xc(" ",i.filteredFiles().length," de ",i.totalFiles," arquivos "),A(),de(i.filteredFiles().length>0?43:44),A(6),gn("Angular ",i.angularVersion," \xB7 SSG \xB7 Hospedado via GitHub Pages"))},dependencies:[hd,xa,Gr,Ca,Fl,Ol,kx,eh,Jf,ka,Ql,Aa,Gf,Wf,nd,td,Ux,zx],styles:["[_nghost-%COMP%]{display:block}.page[_ngcontent-%COMP%]{width:min(100% - 2rem,68rem);margin-inline:auto;padding:clamp(2.5rem,6vw,4.5rem) 0 2rem}.skip-link[_ngcontent-%COMP%]{position:fixed;top:.75rem;left:.75rem;z-index:10;padding:.65rem 1rem;border-radius:.5rem;background:var(--%NS%mat-sys-primary);color:var(--%NS%mat-sys-on-primary);font-weight:600;transform:translateY(-200%);transition:transform .16s ease}.skip-link[_ngcontent-%COMP%]:focus{transform:translateY(0)}.hero[_ngcontent-%COMP%]{display:flex;flex-direction:column;align-items:center;text-align:center}.hero__icon[_ngcontent-%COMP%]{display:grid;place-items:center;width:4.75rem;height:4.75rem;margin-bottom:1.35rem;border:1px solid color-mix(in srgb,var(--%NS%mat-sys-primary) 40%,transparent);border-radius:1.5rem;background:linear-gradient(145deg,color-mix(in srgb,var(--%NS%mat-sys-primary) 20%,transparent),transparent),var(--%NS%mat-sys-surface-container);box-shadow:0 20px 55px color-mix(in srgb,#000 35%,transparent),inset 0 1px #ffffff14}.hero__icon[_ngcontent-%COMP%]   mat-icon[_ngcontent-%COMP%]{width:2.4rem;height:2.4rem;color:var(--%NS%mat-sys-primary);font-size:2.4rem}.hero__eyebrow[_ngcontent-%COMP%]{margin:0 0 .55rem;color:var(--%NS%mat-sys-primary);font-size:.76rem;font-weight:700;letter-spacing:.16em;text-transform:uppercase}h1[_ngcontent-%COMP%]{margin:0;font-size:clamp(2.2rem,5vw,3.4rem);font-weight:750;letter-spacing:-.045em;line-height:1.06}.hero__subtitle[_ngcontent-%COMP%]{max-width:38rem;margin:1rem 0 0;color:var(--%NS%mat-sys-on-surface-variant);font-size:clamp(.98rem,1.6vw,1.08rem);line-height:1.6}.hero__meta[_ngcontent-%COMP%]{display:flex;flex-wrap:wrap;justify-content:center;gap:.5rem;margin-top:1.4rem}.hero__meta[_ngcontent-%COMP%]   span[_ngcontent-%COMP%]{display:inline-flex;align-items:center;gap:.35rem;padding:.4rem .7rem;border:1px solid color-mix(in srgb,var(--%NS%mat-sys-outline) 45%,transparent);border-radius:999px;background:color-mix(in srgb,var(--%NS%mat-sys-surface-container) 65%,transparent);color:var(--%NS%mat-sys-on-surface-variant);font-size:.78rem;font-weight:500}.hero__meta[_ngcontent-%COMP%]   mat-icon[_ngcontent-%COMP%]{width:1rem;height:1rem;color:var(--%NS%mat-sys-primary);font-size:1rem}.toolbar[_ngcontent-%COMP%]{display:flex;flex-wrap:wrap;align-items:center;gap:1rem 1.35rem;margin-top:clamp(2rem,4vw,3rem);padding:1rem 1.1rem;border:1px solid color-mix(in srgb,var(--%NS%mat-sys-outline) 35%,transparent);border-radius:1.25rem;background:color-mix(in srgb,var(--%NS%mat-sys-surface-container-low) 82%,transparent);box-shadow:0 24px 60px color-mix(in srgb,#000 20%,transparent);-webkit-backdrop-filter:blur(14px);backdrop-filter:blur(14px)}.search[_ngcontent-%COMP%]{flex:1 1 20rem;min-width:0}.filters[_ngcontent-%COMP%]{flex:1 1 auto}.filters[_ngcontent-%COMP%]   .filters__count[_ngcontent-%COMP%]{margin-left:.1rem;padding:.05rem .4rem;border-radius:999px;background:color-mix(in srgb,var(--%NS%mat-sys-on-surface) 12%,transparent);font-size:.7rem;font-weight:700}.files[_ngcontent-%COMP%]{margin-top:clamp(2rem,4vw,2.75rem)}.files__header[_ngcontent-%COMP%]{display:flex;align-items:baseline;justify-content:space-between;gap:1rem;margin-bottom:1rem}.files__header[_ngcontent-%COMP%]   h2[_ngcontent-%COMP%]{margin:0;font-size:1.2rem;font-weight:650;letter-spacing:-.02em}.files__count[_ngcontent-%COMP%]{color:var(--%NS%mat-sys-on-surface-variant);font-size:.82rem;white-space:nowrap}.files__grid[_ngcontent-%COMP%]{display:grid;gap:.85rem}.empty-state[_ngcontent-%COMP%]{display:flex;flex-direction:column;align-items:center;padding:3rem 1.5rem;border-color:color-mix(in srgb,var(--%NS%mat-sys-outline) 45%,transparent);text-align:center}.empty-state[_ngcontent-%COMP%]   mat-icon[_ngcontent-%COMP%]{width:2.5rem;height:2.5rem;color:var(--%NS%mat-sys-on-surface-variant);font-size:2.5rem}.empty-state[_ngcontent-%COMP%]   h2[_ngcontent-%COMP%]{margin:.8rem 0 .35rem;font-size:1.15rem}.empty-state[_ngcontent-%COMP%]   p[_ngcontent-%COMP%]{margin:0 0 1.15rem;color:var(--%NS%mat-sys-on-surface-variant)}.footer[_ngcontent-%COMP%]{display:flex;align-items:center;justify-content:center;gap:.4rem;margin-top:3rem;padding-top:1.5rem;border-top:1px solid color-mix(in srgb,var(--%NS%mat-sys-outline) 25%,transparent);color:var(--%NS%mat-sys-on-surface-variant);font-size:.8rem;text-align:center}.footer[_ngcontent-%COMP%]   mat-icon[_ngcontent-%COMP%]{width:1rem;height:1rem;color:var(--%NS%mat-sys-primary);font-size:1rem}@media(min-width:900px){.files__grid[_ngcontent-%COMP%]{grid-template-columns:repeat(2,minmax(0,1fr))}}"]})};sf(gd,tC).catch(t=>console.error(t));
