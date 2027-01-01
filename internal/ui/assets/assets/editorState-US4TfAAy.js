import{Au as e,Cc as t,Co as n,Dc as r,Ds as i,Ec as a,Ef as o,Es as s,Fu as c,Gs as l,Ic as u,Kf as d,Oc as f,Pc as p,Qp as m,Ru as ee,Sc as h,Uf as g,Vc as _,Wf as v,Ws as y,Xs as b,bc as te,co as ne,cp as re,ep as x,ff as S,hc as ie,ic as C,il as ae,jo as oe,lc as w,oc as T,pc as se,uc as ce,ud as le,wc as ue,xp as E}from"./textModel-bl6p4EBS.js";import{M as D,ot as de,vt as fe}from"./actionbar-Ch0D5AqW.js";var O=l,pe=class extends v{constructor(e){super(),this.containerDomNode=document.createElement(`div`),this.containerDomNode.className=`monaco-hover`,this.containerDomNode.classList.toggle(`fade-in`,!!e),this.containerDomNode.tabIndex=0,this.containerDomNode.setAttribute(`role`,`tooltip`),this.contentsDomNode=document.createElement(`div`),this.contentsDomNode.className=`monaco-hover-content`,this.scrollbar=this._register(new de(this.contentsDomNode,{consumeMouseWheelIfScrollbarIsNeeded:!0})),this.containerDomNode.appendChild(this.scrollbar.getDomNode())}onContentsChanged(){this.scrollbar.scanDomNode()}},me=class e extends v{static render(t,n,r){return new e(t,n,r)}constructor(e,t,n){super(),this.actionLabel=t.label,this.actionKeybindingLabel=n,this.actionContainer=w(e,O(`div.action-container`)),this.actionContainer.setAttribute(`tabindex`,`0`),this.action=w(this.actionContainer,O(`a.action`)),this.action.setAttribute(`role`,`button`),t.iconClass&&w(this.action,O(`span.icon`)).classList.add(...t.iconClass.split(` `)),this.actionRenderedLabel=n?`${t.label} (${n})`:t.label;let r=w(this.action,O(`span`));r.textContent=this.actionRenderedLabel,this._store.add(new k(this.actionContainer,t.run)),this._store.add(new A(this.actionContainer,t.run,[3,10])),this.setEnabled(!0)}setEnabled(e){e?(this.actionContainer.classList.remove(`disabled`),this.actionContainer.removeAttribute(`aria-disabled`)):(this.actionContainer.classList.add(`disabled`),this.actionContainer.setAttribute(`aria-disabled`,`true`))}};function he(e,t){return e&&t?E(7,`Inspect this in the accessible view with {0}.`,t):e?E(8,`Inspect this in the accessible view via the command Open Accessible View which is currently not triggerable via keybinding.`):``}var k=class extends v{constructor(e,t){super(),this._register(C(e,b.CLICK,n=>{n.stopPropagation(),n.preventDefault(),t(e)}))}},A=class extends v{constructor(t,n,r){super(),this._register(C(t,b.KEY_DOWN,i=>{let a=new e(i);r.some(e=>a.equals(e))&&(i.stopPropagation(),i.preventDefault(),n(t))}))}},ge=y(`openerService`),_e=`default`;function ve(e,t){return e.with({fragment:`${t.startLineNumber},${t.startColumn}${t.endLineNumber?`-${t.endLineNumber}${t.endColumn?`,${t.endColumn}`:``}`:``}`})}function ye(e){let t,n=/^L?(\d+)(?:,(\d+))?(-L?(\d+)(?:,(\d+))?)?/.exec(e.fragment);return n&&(t={startLineNumber:parseInt(n[1]),startColumn:n[2]?parseInt(n[2]):1,endLineNumber:n[4]?parseInt(n[4]):void 0,endColumn:n[4]?n[5]?parseInt(n[5]):1:void 0},e=e.with({fragment:``})),{selection:t,uri:e}}var j;(function(e){e[e.AVOID=0]=`AVOID`,e[e.ALIGN=1]=`ALIGN`})(j||={});function M(e,t,n){let r=n.mode===j.ALIGN?n.offset:n.offset+n.size,i=n.mode===j.ALIGN?n.offset+n.size:n.offset;return n.position===0?t<=e-r?{position:r,result:`ok`}:t<=i?{position:i-t,result:`flipped`}:{position:Math.max(e-t,0),result:`overlap`}:t<=i?{position:i-t,result:`ok`}:t<=e-r&&i<t/2?{position:r,result:`flipped`}:{position:0,result:`overlap`}}function N(e,t,n,r){let i=r?.anchorAlignment??0,a=r?.anchorPosition??0,o=r?.anchorAxisAlignment??0,s,c;if(o===0){let r={offset:n.top-e.top,size:n.height,position:a===0?0:1},o={offset:n.left,size:n.width,position:i===0?0:1,mode:j.ALIGN},l=M(e.height,t.height,r);s=l.position+e.top,l.result===`flipped`&&(a=+(a===0)),D.intersects({start:s,end:s+t.height},{start:r.offset,end:r.offset+r.size})&&(o.mode=j.AVOID);let u=M(e.width,t.width,o);c=u.position,u.result===`flipped`&&(i=+(i===0))}else{let r={offset:n.left,size:n.width,position:i===0?0:1},o={offset:n.top,size:n.height,position:a===0?0:1,mode:j.ALIGN},l=M(e.width,t.width,r);c=l.position,l.result===`flipped`&&(i=+(i===0)),D.intersects({start:c,end:c+t.width},{start:r.offset,end:r.offset+r.size})&&(o.mode=j.AVOID);let u=M(e.height,t.height,o);s=u.position+e.top,u.result===`flipped`&&(a=+(a===0))}let l=e.width-(c+t.width),u=e.height-(s+t.height);return{top:s,left:c,bottom:u,right:l,anchorAlignment:i,anchorPosition:a}}function P(e,t,n,r){if(!e||[e.x,e.y,e.width,e.height,t.top,t.left,t.width,t.height,n.width,n.height,r.top,r.left].some(e=>!Number.isFinite(e))||e.height<=0)return r;let i=Math.min(e.height,t.height);if(i<=0)return r;let a=F(e.x,0,t.width),o=F(e.x+e.width,a,t.width),s=[{side:`left`,start:t.left,end:t.left+a},{side:`right`,start:t.left+o,end:t.left+t.width}].filter(e=>e.end-e.start>0),c=t.top,l=t.top+i,u=(e,t,r)=>I(e,e+n.height,c,l)&&I(t,t+n.width,r.start,r.end),d=s.filter(e=>u(r.top,r.left,e));if(d.length===0)return r;if(l+n.height<=t.top+t.height)return{top:l,left:r.left};if(d.length===1){let e=d[0],i=e.side===`left`?e.end:e.start-n.width;if(i>=t.left&&i+n.width<=t.left+t.width&&!s.some(e=>u(r.top,i,e)))return{top:r.top,left:i}}return{top:Math.max(t.top,t.top+t.height-n.height),left:r.left}}function F(e,t,n){return Math.min(Math.max(e,t),n)}function I(e,t,n,r){return e<r&&n<t}function L(e){return e===4||e===5}function be(e){let t=e;return!!t&&typeof t.x==`number`&&typeof t.y==`number`}function R(e,t){if(!t?.length)return!0;for(let n=e;n;){let e=n;if(t.every(t=>typeof t==`string`?e.classList.contains(t):t.some(t=>e.classList.contains(t))))return!0;if(e.parentElement)n=e.parentElement;else{let t=e.getRootNode();n=t instanceof ShadowRoot&&_(t.host)?t.host:null}}return!1}var z=`context-view-menu-motion`,B=`context-view-menu-motion-closing`,xe=[[`modern-ui`,`modern-ui-frosted-glass`],`monaco-enable-motion`],V=`--vscode-context-view-close-animation-duration`,H=`--vscode-context-view-menu-motion-shadow`,U=`--vscode-context-view-menu-motion-backdrop-opacity`,W=`--vscode-context-view-menu-motion-close-start-opacity`,G=`--vscode-context-view-menu-motion-close-start-transform`,K=`cubic-bezier(0.22, 1, 0.36, 1)`,Se={className:B,duration:150,requiredAncestorClasses:xe};function q(e){return`
	${e} .context-view.${z} {
		animation: none;
		box-shadow: none;
		overflow: visible;
	}

	${e} .context-view.${z} > .monaco-scrollable-element {
		animation: context-view-menu-motion-open 250ms ${K} backwards;
		box-shadow: var(${H});
		transform-origin: top left;
		will-change: opacity;
	}

	${e} .context-view.${z}.right > .monaco-scrollable-element {
		transform-origin: top right;
	}

	${e} .context-view.${z}.top > .monaco-scrollable-element {
		transform-origin: bottom left;
	}

	${e} .context-view.${z}.top.right > .monaco-scrollable-element {
		transform-origin: bottom right;
	}

	${e} .context-view.${z}.${B} > .monaco-scrollable-element {
		animation: context-view-menu-motion-close var(${V}) ${K} both;
		pointer-events: none;
	}

	@keyframes context-view-menu-motion-open {
		from, to {
			${U}: 100%;
		}

		0% {
			opacity: 0;
			transform: scale(0.97);
		}

		100% {
			opacity: 1;
			transform: scale(1);
		}
	}

	@keyframes context-view-menu-motion-close {
		from, to {
			${U}: 100%;
		}

		0% {
			opacity: var(${W}, 1);
			transform: var(${G}, scale(1));
		}

		100% {
			opacity: 0;
			transform: scale(0.99);
		}
	}`}var Ce;function we(){Ce||=fe(void 0,e=>{e.textContent=q(`.modern-ui.monaco-enable-motion`)})}function Te(e,t,n,r,i,a,o,s){let c=.01,l=e+t<=n+c,u=l||e+c>=n+r,d=Math.abs(e+t-(n+r))<=c&&Math.abs(e-n)>c,f=[l||!u&&d?`nearestEnd`:`nearest`];u||f.push(`start`,`end`);let p=l?n:n+r,m=Math.abs(e+t-p)<=c?p-e+i:void 0;for(let e of f){let t=te(i,s,e,a,m);if((t>=0||i+t>=-.001)&&(t<=0||i+a+t<=o+.001))return t}return 0}function Ee(e,t,n,r,i,a,o){let s=(e,t,n,r,i,o,s)=>e+Te(e,t,r,i,e-o,n,s,a),c={top:s(e.top,t.height,n.height,r.top,r.height,i.top,i.height),left:s(e.left,t.width,n.width,r.left,r.width,i.left,i.width)},l=e=>P(o,i,n,e)===e;return l(e)?[c,{top:e.top,left:c.left},{top:c.top,left:e.left}].find(l)??e:c}function J(e){if(_(e)){let t=h(e);return{top:t.top,left:t.left,width:t.width,height:t.height}}return be(e)?{top:e.y,left:e.x,width:e.width||1,height:e.height||2}:{top:e.posy,left:e.posx,width:2,height:2}}function Y(e){let t=e.activeElement;for(;t?.shadowRoot?.activeElement;)t=t.shadowRoot.activeElement;return t}var De=class e extends v{static{this.BUBBLE_UP_EVENTS=[`click`,`keydown`,`focus`,`blur`]}static{this.BUBBLE_DOWN_EVENTS=[`click`]}static{this.ISOLATED_KEY_EVENTS=[`keydown`,`keyup`,`keypress`]}constructor(e,t,n={}){super(),this.options=n,this.container=null,this.useFixedPosition=!1,this.useShadowDOM=!1,this.delegate=null,this.toDisposeOnClean=v.None,this.toDisposeOnSetContainer=v.None,this.shadowRoot=null,this.shadowRootHostElement=null,this.domPosition=1,this.toDisposeOnPopoverHide=this._register(new d),this.focusToRestore=null,this.showCount=0,we(),this.view=l(`.context-view`),p(this.view),this.setContainer(e,t),this._register(x(()=>this.setContainer(null,1)))}setContainer(t,n){let r=this.domPosition,i=this.useShadowDOM,a=n===3||n===5,o=t===this.container&&i===a&&L(r)===L(n);if(this.container&&!o&&L(r)&&(this.hide(void 0,!0),this.completeHideAnimation()),this.domPosition=n,this.useFixedPosition=n!==1,this.useShadowDOM=a,!o&&(this.container&&=(this.toDisposeOnSetContainer.dispose(),this.view.remove(),this.view.removeAttribute(`popover`),this.shadowRoot&&(this.shadowRoot=null,this.shadowRootHostElement?.remove(),this.shadowRootHostElement=null),null),t)){this.container=t;let r=L(n);if(this.useShadowDOM){this.shadowRootHostElement=l(`.shadow-root-host`),Object.assign(this.shadowRootHostElement.style,{position:`fixed`,top:`0`,left:`0`,width:`0`,height:`0`}),r?this.shadowRootHostElement.setAttribute(`popover`,`manual`):this.container.appendChild(this.shadowRootHostElement),this.shadowRoot=this.shadowRootHostElement.attachShadow({mode:`open`});let e=document.createElement(`style`);e.textContent=Ae,this.shadowRoot.appendChild(e),this.shadowRoot.appendChild(this.view),this.shadowRoot.appendChild(l(`slot`))}else r?this.view.setAttribute(`popover`,`manual`):this.container.appendChild(this.view);let i=new d;if(r){let t=this.getPopoverElement();e.ISOLATED_KEY_EVENTS.forEach(e=>{i.add(C(t,e,e=>e.stopPropagation()))})}e.BUBBLE_UP_EVENTS.forEach(e=>{i.add(T(this.container,e,e=>{this.onDOMEvent(e,!1)}))}),e.BUBBLE_DOWN_EVENTS.forEach(e=>{i.add(T(this.container,e,e=>{this.onDOMEvent(e,!0)},!0))}),this.toDisposeOnSetContainer=i}}show(e){this.showCount++,this.completeHideAnimation(),this.isVisible()&&this.hide(void 0,!0);let t=Y(this.container?.ownerDocument??se());this.focusToRestore=_(t)?t:null,L(this.domPosition)&&this.showPopover(),ce(this.view),this.view.className=`context-view monaco-component`,this.view.style.top=`0px`,this.view.style.left=`0px`;let n=`${2575+(e.layer??0)}`;this.view.style.zIndex=n,this.shadowRootHostElement&&(this.shadowRootHostElement.style.zIndex=n),this.view.style.position=this.useFixedPosition?`fixed`:`absolute`,ae(this.view),this.toDisposeOnClean=e.render(this.view,{domPosition:this.domPosition})||v.None,this.delegate=e,L(this.domPosition)&&this.trackPopoverOwner(),this.doLayout(),this.delegate===e&&e.focus?.()}getViewElement(){return this.view}getPopoverElement(){return this.shadowRootHostElement??this.view}showPopover(){let e=this.container;if(!e)return;let t=this.getPopoverElement();if(typeof t.showPopover==`function`&&e.isConnected)try{t.parentElement!==e&&(ke(e),e.appendChild(t)),t.matches(`:popover-open`)||t.showPopover();return}catch(e){m(e)}t.remove();let n=this.options.getFallbackContainer?.(e)??f(e).document.body;this.setContainer(n,this.domPosition===5?3:2)}trackPopoverOwner(){let e=this.container;if(!e)return;let t=this.getPopoverElement(),n=f(e);this.toDisposeOnPopoverHide.add(C(n,b.POINTER_DOWN,n=>{let r=n.composedPath();!r.includes(t)&&!r.includes(e)&&this.hideWithoutRestoringFocus()},!0));let r=n.ResizeObserver;if(typeof r==`function`){let t=new r(()=>this.checkPopoverOwner());t.observe(e),this.toDisposeOnPopoverHide.add(x(()=>t.disconnect()))}}isPopoverOwnerLost(){let e=this.container;return!e||!e.isConnected||e.getClientRects().length===0}checkPopoverOwner(){return this.isVisible()&&L(this.domPosition)&&this.isPopoverOwnerLost()?(this.hideWithoutRestoringFocus(),!1):!0}hideWithoutRestoringFocus(){this.focusToRestore=null,this.hide(void 0,!0)}restorePopoverFocus(){let e=this.focusToRestore;if(this.focusToRestore=null,!e?.isConnected)return;let t=Y(e.ownerDocument);t&&(t===e.ownerDocument.body||u(t,this.view))&&e.focus()}hidePopover(){this.toDisposeOnPopoverHide.clear();let e=this.getPopoverElement();e.hasAttribute(`popover`)&&e.matches(`:popover-open`)&&e.hidePopover(),e.remove()}layout(){this.isVisible()&&(this.delegate.canRelayout===!1&&!(re&&c.pointerEvents)?this.hide():(this.delegate?.layout?.(),this.doLayout()))}doLayout(){if(!this.isVisible()||!this.checkPopoverOwner())return;let e=J(this.delegate.getAnchor()),n=this.container?f(this.container):ie(),i={top:n.pageYOffset,left:n.pageXOffset,width:n.innerWidth,height:n.innerHeight};this.view.classList.toggle(`fixed`,this.useFixedPosition),this.view.style.top=`0px`,this.view.style.left=`0px`;let o=h(this.view),s=t(this.view),c={width:r(this.view)*s,height:a(this.view)*s},l=this.delegate.anchorPosition,u=N(i,c,e,{anchorAlignment:this.delegate.anchorAlignment,anchorPosition:l,anchorAxisAlignment:this.delegate.anchorAxisAlignment}),d=ee(n),p=P(d,i,c,u);this.view.classList.remove(`top`,`bottom`,`left`,`right`),p===u?(this.view.classList.add(u.anchorPosition===0?`bottom`:`top`),this.view.classList.add(u.anchorAlignment===0?`left`:`right`)):(this.view.classList.add(p.top>=e.top+e.height?`bottom`:`top`),this.view.classList.add(p.left>=e.left?`left`:`right`));let{top:m,left:g}=Ee(p,c,{width:o.width,height:o.height},e,i,n.devicePixelRatio,d);this.view.style.top=`${(m-o.top)/s}px`,this.view.style.left=`${(g-o.left)/s}px`,this.view.style.width=`initial`}hide(e,t=!1){if(this.hidingContextView){t&&this.completeHideAnimation();return}let n=this.delegate;if(this.delegate=null,!n)return;let r=this.toDisposeOnClean;this.toDisposeOnClean=v.None,n.onHide?.(e);let i=L(this.domPosition);if(i){this.toDisposeOnPopoverHide.clear();let e=this.showCount;if(this.restorePopoverFocus(),this.showCount!==e){r.dispose();return}}else this.focusToRestore=null;let a=n.closeAnimation;if(!t&&a&&a.duration>0&&R(this.view,a.requiredAncestorClasses)){this.view.style.setProperty(V,`${a.duration}ms`),this.prepareMenuCloseAnimation(),this.view.inert=!0,this.view.classList.add(a.className);let e=setTimeout(()=>this.completeHideAnimation(),a.duration);this.hidingContextView={disposable:x(()=>clearTimeout(e)),toDispose:r,className:a.className}}else p(this.view),i&&this.hidePopover(),r.dispose()}isVisible(){return!!this.delegate}completeHideAnimation(){let e=this.hidingContextView;e&&(this.hidingContextView=void 0,e.disposable.dispose(),this.view.classList.remove(e.className),this.view.style.removeProperty(V),this.view.style.removeProperty(W),this.view.style.removeProperty(G),p(this.view),this.view.inert=!1,L(this.domPosition)&&this.hidePopover(),e.toDispose.dispose())}prepareMenuCloseAnimation(){if(!this.view.classList.contains(`context-view-menu-motion`))return;let e=Array.from(this.view.children).find(e=>_(e)&&e.classList.contains(`monaco-scrollable-element`));if(!_(e))return;let t=f(e).getComputedStyle(e);this.view.style.setProperty(W,t.opacity),this.view.style.setProperty(G,t.transform)}onDOMEvent(e,t){this.delegate&&(this.delegate.onDOMEvent?this.delegate.onDOMEvent(e,f(e).document.activeElement):t&&!u(e.target,this.container)&&this.hide())}dispose(){this.hide(void 0,!0),this.completeHideAnimation(),super.dispose()}},Oe=`
	.context-view[popover],
	.shadow-root-host[popover] {
		position: fixed;
		inset: auto;
		width: auto;
		height: auto;
		margin: 0;
		padding: 0;
		border: 0;
		overflow: visible;
		color: inherit;
		background: transparent;
	}
`,X=new WeakSet;function ke(e){let t=ue(e);if(t&&!X.has(t)){X.add(t);let n=e.ownerDocument.createElement(`style`);n.textContent=Oe,t.appendChild(n)}}var Ae=`
	:host {
		all: initial; /* 1st rule so subsequent properties are reset. */
	}

	.codicon[class*='codicon-'] {
		font: normal normal normal 16px/1 codicon;
		display: inline-block;
		text-decoration: none;
		text-rendering: auto;
		text-align: center;
		-webkit-font-smoothing: antialiased;
		-moz-osx-font-smoothing: grayscale;
		user-select: none;
		-webkit-user-select: none;
		-ms-user-select: none;
	}

	:host {
		font-family: -apple-system, BlinkMacSystemFont, "Segoe WPC", "Segoe UI", "HelveticaNeue-Light", system-ui, "Ubuntu", "Droid Sans", sans-serif;
	}

	:host-context(.mac) { font-family: -apple-system, BlinkMacSystemFont, sans-serif; }
	:host-context(.mac:lang(zh-Hans)) { font-family: -apple-system, BlinkMacSystemFont, "PingFang SC", "Hiragino Sans GB", sans-serif; }
	:host-context(.mac:lang(zh-Hant)) { font-family: -apple-system, BlinkMacSystemFont, "PingFang TC", sans-serif; }
	:host-context(.mac:lang(ja)) { font-family: -apple-system, BlinkMacSystemFont, "Hiragino Kaku Gothic Pro", sans-serif; }
	:host-context(.mac:lang(ko)) { font-family: -apple-system, BlinkMacSystemFont, "Apple SD Gothic Neo", "Nanum Gothic", "AppleGothic", sans-serif; }

	:host-context(.windows) { font-family: "Segoe WPC", "Segoe UI", sans-serif; }
	:host-context(.windows:lang(zh-Hans)) { font-family: "Segoe WPC", "Segoe UI", "Microsoft YaHei", sans-serif; }
	:host-context(.windows:lang(zh-Hant)) { font-family: "Segoe WPC", "Segoe UI", "Microsoft Jhenghei", sans-serif; }
	:host-context(.windows:lang(ja)) { font-family: "Segoe WPC", "Segoe UI", "Yu Gothic UI", "Meiryo UI", sans-serif; }
	:host-context(.windows:lang(ko)) { font-family: "Segoe WPC", "Segoe UI", "Malgun Gothic", "Dotom", sans-serif; }

	:host-context(.linux) { font-family: system-ui, "Ubuntu", "Droid Sans", sans-serif; }
	:host-context(.linux:lang(zh-Hans)) { font-family: system-ui, "Ubuntu", "Droid Sans", "Source Han Sans SC", "Source Han Sans CN", "Source Han Sans", sans-serif; }
	:host-context(.linux:lang(zh-Hant)) { font-family: system-ui, "Ubuntu", "Droid Sans", "Source Han Sans TC", "Source Han Sans TW", "Source Han Sans", sans-serif; }
	:host-context(.linux:lang(ja)) { font-family: system-ui, "Ubuntu", "Droid Sans", "Source Han Sans J", "Source Han Sans JP", "Source Han Sans", sans-serif; }
	:host-context(.linux:lang(ko)) { font-family: system-ui, "Ubuntu", "Droid Sans", "Source Han Sans K", "Source Han Sans JR", "Source Han Sans", "UnDotum", "FBaekmuk Gulim", sans-serif; }
	${q(`:host-context(.modern-ui.monaco-enable-motion)`)}
`,Z=class{constructor(e,t,n=t){this.modifierLabels=[null],this.modifierLabels[2]=e,this.modifierLabels[1]=t,this.modifierLabels[3]=n}toLabel(e,t,n){if(t.length===0)return null;let r=[];for(let i=0,a=t.length;i<a;i++){let a=t[i],o=n(a);if(o===null)return null;r[i]=Fe(a,o,this.modifierLabels[e])}return r.join(` `)}},je=new Z({ctrlKey:`⌃`,shiftKey:`⇧`,altKey:`⌥`,metaKey:`⌘`,separator:``},{ctrlKey:E(39,`Ctrl`),shiftKey:E(40,`Shift`),altKey:E(41,`Alt`),metaKey:E(42,`Windows`),separator:`+`},{ctrlKey:E(43,`Ctrl`),shiftKey:E(44,`Shift`),altKey:E(45,`Alt`),metaKey:E(46,`Super`),separator:`+`}),Me=new Z({ctrlKey:E(47,`Control`),shiftKey:E(48,`Shift`),altKey:E(49,`Option`),metaKey:E(50,`Command`),separator:`+`},{ctrlKey:E(51,`Control`),shiftKey:E(52,`Shift`),altKey:E(53,`Alt`),metaKey:E(54,`Windows`),separator:`+`},{ctrlKey:E(55,`Control`),shiftKey:E(56,`Shift`),altKey:E(57,`Alt`),metaKey:E(58,`Super`),separator:`+`}),Ne=new Z({ctrlKey:`Ctrl`,shiftKey:`Shift`,altKey:`Alt`,metaKey:`Cmd`,separator:`+`},{ctrlKey:`Ctrl`,shiftKey:`Shift`,altKey:`Alt`,metaKey:`Super`,separator:`+`}),Pe=new Z({ctrlKey:`ctrl`,shiftKey:`shift`,altKey:`alt`,metaKey:`cmd`,separator:`+`},{ctrlKey:`ctrl`,shiftKey:`shift`,altKey:`alt`,metaKey:`win`,separator:`+`},{ctrlKey:`ctrl`,shiftKey:`shift`,altKey:`alt`,metaKey:`meta`,separator:`+`});function Fe(e,t,n){if(t===null)return``;let r=[];return e.ctrlKey&&r.push(n.ctrlKey),e.shiftKey&&r.push(n.shiftKey),e.altKey&&r.push(n.altKey),e.metaKey&&r.push(n.metaKey),t!==``&&r.push(t),r.join(n.separator)}var Q=y(`IEditorCancelService`),$=new i(`cancellableOperation`,!1,E(1e3,`Whether the editor runs a cancellable operation, e.g. like 'Peek References'`));ne(Q,class{constructor(){this._tokens=new WeakMap}add(e,t){let n=this._tokens.get(e);n||(n=e.invokeWithinContext(e=>({key:$.bindTo(e.get(s)),tokens:new g})),this._tokens.set(e,n));let r;return n.key.set(!0),r=n.tokens.push(t),()=>{r&&=(r(),n.key.set(!n.tokens.isEmpty()),void 0)}}cancel(e){let t=this._tokens.get(e);if(!t)return;let n=t.tokens.pop();n&&(n.cancel(),t.key.set(!t.tokens.isEmpty()))}},1);var Ie=class extends o{constructor(e,t){super(t),this.editor=e,this._unregister=e.invokeWithinContext(t=>t.get(Q).add(e,this))}dispose(){this._unregister(),super.dispose()}};oe(new class extends n{constructor(){super({id:`editor.cancelOperation`,kbOpts:{weight:100,primary:9},precondition:$})}runEditorCommand(e,t){e.get(Q).cancel(t)}});var Le=class e{constructor(e,t){if(this.flags=t,this.flags&1){let t=e.getModel();this.modelVersionId=t?le(`{0}#{1}`,t.uri.toString(),t.getVersionId()):null}else this.modelVersionId=null;this.position=this.flags&4?e.getPosition():null,this.selection=this.flags&2?e.getSelection():null,this.flags&8?(this.scrollLeft=e.getScrollLeft(),this.scrollTop=e.getScrollTop()):(this.scrollLeft=-1,this.scrollTop=-1)}_equals(t){if(!(t instanceof e))return!1;let n=t;return!(this.modelVersionId!==n.modelVersionId||this.scrollLeft!==n.scrollLeft||this.scrollTop!==n.scrollTop||!this.position&&n.position||this.position&&!n.position||this.position&&n.position&&!this.position.equals(n.position)||!this.selection&&n.selection||this.selection&&!n.selection||this.selection&&n.selection&&!this.selection.equalsRange(n.selection))}validate(t){return this._equals(new e(t,this.flags))}},Re=class extends Ie{constructor(e,t,n,r){super(e,r),this._listener=new d,t&4&&this._listener.add(e.onDidChangeCursorPosition(e=>{n&&S.containsPosition(n,e.position)||this.cancel()})),t&2&&this._listener.add(e.onDidChangeCursorSelection(e=>{n&&S.containsRange(n,e.selection)||this.cancel()})),t&8&&this._listener.add(e.onDidScrollChange(e=>this.cancel())),t&1&&(this._listener.add(e.onDidChangeModel(e=>this.cancel())),this._listener.add(e.onDidChangeModelContent(e=>this.cancel())))}dispose(){this._listener.dispose(),super.dispose()}},ze=class extends o{constructor(e,t){super(t),this._listener=e.onDidChangeContent(()=>this.cancel())}dispose(){this._listener.dispose(),super.dispose()}};export{pe as A,N as C,ve as D,ye as E,he as M,k as O,M as S,_e as T,Se as _,Ne as a,L as b,V as c,W as d,G as f,De as g,H as h,Me as i,A as j,me as k,U as l,K as m,Re as n,je as o,B as p,ze as r,Pe as s,Le as t,z as u,J as v,ge as w,P as x,R as y};