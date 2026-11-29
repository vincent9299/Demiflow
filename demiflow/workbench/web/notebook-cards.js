import {presentDataFrame} from './notebook-dataframe.js';

const icons={save:'M4 3h13l3 3v15H4zM8 3v6h8V3M8 20v-7h8v7',cell:'M3 4h18v11H3zM8 20h8m-4-4v8',markdown:'M4 6h16M4 12h11M4 18h14',check:'m5 12 5 5 9-10',edit:'M4 20h4l10.5-10.5a2.1 2.1 0 0 0-3-3L5 17v3',run:'m8 5 11 7-11 7z',code:'m8 7-5 5 5 5m8-10 5 5-5 5'};
function element(doc,tag,cls,text){
  const node=doc.createElement(tag);if(cls)node.className=cls;if(text!==undefined)node.textContent=text;return node;
}
function icon(doc,name,label,action){
  const button=element(doc,'button','df-card-icon');button.type='button';button.title=label;button.setAttribute('aria-label',label);
  const svg=doc.createElementNS('http://www.w3.org/2000/svg','svg'),path=doc.createElementNS(svg.namespaceURI,'path');
  svg.setAttribute('viewBox','0 0 24 24');svg.setAttribute('aria-hidden','true');path.setAttribute('d',icons[name]);svg.append(path);button.append(svg);button.onclick=action;return button;
}

const NO_PYTHON_MSG='当前项目尚未配置业务 Python 环境（Notebook 内核不继承平台环境），请先在右上角「设置 → 项目设置」中指定独立 Python 路径。';

function detectCellTools(source){
  if(!source||!source.includes('data_tools'))return [];
  const found=[];
  const seen=new Set();
  const add=name=>{const clean=name.trim().split(/\s+as\s+/)[0].trim();if(clean&&/^[A-Za-z_]\w*$/.test(clean)&&!seen.has(clean)){seen.add(clean);found.push(clean);}};
  for(const match of source.matchAll(/from\s+(?:[\w.]+\.)?data_tools(?:\.([\w.]+))?\s+import\s+\(?([^#\n)]+)/g)){
    const submod=match[1]||'';
    for(const part of match[2].split(','))add(part);
    if(!match[2].trim()&&submod)add(submod.split('.').pop());
  }
  for(const match of source.matchAll(/import\s+(?:[\w.]+\.)?data_tools\.([\w.]+)/g)){
    add(match[1].split('.').pop());
  }
  return found;
}

export function mountCards({desk,controls,panel,storage,app,alive,permissions,hasProjectPython,loadTools,openTool}){
  const book=panel.content,doc=book.node.ownerDocument,win=doc.defaultView;
  const frameTables='.jp-RenderedHTMLCommon table.dataframe';
  const renderTables=node=>{
    if(node.matches?.(frameTables))presentDataFrame(node);
    node.querySelectorAll?.(frameTables).forEach(presentDataFrame);
  };
  let toolDefs=null;
  async function ensureTools(){
    if(toolDefs||!loadTools)return toolDefs||[];
    try{
      const index=await loadTools();
      if(valid()){toolDefs=index?.definitions||[];schedulePaint();}
    }catch{toolDefs=[];}
    return toolDefs||[];
  }
  function findToolDef(name){
    if(!toolDefs)return null;
    return toolDefs.find(item=>item.symbol===name||item.module?.endsWith('.'+name)||item.module===name)||null;
  }
  const decorated=new Map();
  const resizeKeys=new WeakMap();
  // Jupyter handles arrows in capture phase, before a focused cell child.
  const onResizeKey=event=>resizeKeys.get(event.target)?.(event);
  win.addEventListener('keydown',onResizeKey,true);
  let dead=false,paintFrame=0;
  const valid=()=>!dead&&alive()&&!panel.isDisposed;
  const writable=()=>!!permissions().analysis_write&&!panel.model?.readOnly;
  const cells=()=>book.widgets;
  const selected=()=>book.activeCell?.model?.type==='code'?book.activeCell:null;
  function focusCell(cell){book.deselectAll();book.activeCellIndex=cells().indexOf(cell);}
  function newCell(source=''){
    if(!writable())return null;
    const index=Math.max(0,book.activeCellIndex+1);
    book.model.sharedModel.insertCell(index,{id:crypto.randomUUID(),cell_type:'code',source,metadata:{},outputs:[],execution_count:null});
    book.deselectAll();book.activeCellIndex=index;book.activeCell?.node.scrollIntoView({block:'nearest'});return book.activeCell;
  }
  function newMarkdownCell(source='## '){
    if(!writable())return null;
    const index=Math.max(0,book.activeCellIndex+1);
    book.model.sharedModel.insertCell(index,{id:crypto.randomUUID(),cell_type:'markdown',source,metadata:{}});
    book.deselectAll();book.activeCellIndex=index;
    const cell=book.activeCell;
    if(cell){
      if('rendered' in cell)cell.rendered=false;
      book.mode='edit';
      cell.node.scrollIntoView({block:'nearest'});
      cell.editor?.focus();
    }
    schedulePaint();
    return cell;
  }
  const addMd=icon(document,'markdown','新建说明（Markdown）',()=>{newMarkdownCell();});
  addMd.disabled=!writable();
  const add=icon(document,'cell','新建代码卡片',()=>{const cell=newCell();cell?.editor?.focus();});
  add.disabled=!writable();controls.append(addMd,add);
  function sourceOf(cell){return cell.model.sharedModel.getSource();}
  function onExecution(model,change){
    if(change.name==='executionState'&&change.newValue==='running'&&model.getMetadata('demiflow_card_needs_run')){
      model.deleteMetadata('demiflow_card_needs_run');schedulePaint();
    }
  }
  function saveButton(cell){
    return icon(doc,'save','保存这张卡片',()=>{if(writable())storage.save(cell.model).catch(()=>schedulePaint());});
  }
  function saveShortcut(event){
    if(event.defaultPrevented||event.isComposing||!(event.ctrlKey||event.metaKey)||event.shiftKey||event.altKey||event.key.toLowerCase()!=='s')return;
    if(event.currentTarget===window&&!desk.contains(event.target))return;
    event.preventDefault();event.stopImmediatePropagation();
    const cell=selected();if(cell&&writable())storage.save(cell.model).catch(()=>schedulePaint());
  }
  storage.changes.addEventListener('change',schedulePaint);
  win.addEventListener('keydown',saveShortcut,true);window.addEventListener('keydown',saveShortcut,true);
  function decorate(){
    paintFrame=0;if(!valid())return;
    for(const [cell,bar] of decorated)if(cell.isDisposed){bar.release();bar.remove();decorated.delete(cell);}
    for(const cell of cells()){
      if(!cell.node.isConnected)continue;
      if(cell.model.type!=='code'){
        let bar=decorated.get(cell);
        if(!bar){
          const toggle=icon(doc,'check','完成并预览说明',()=>{
            if(!('rendered' in cell))return;
            focusCell(cell);
            cell.rendered=!cell.rendered;
            book.mode=cell.rendered?'command':'edit';
            if(!cell.rendered)cell.editor?.focus();
            schedulePaint();
          });
          bar=element(doc,'header','df-cell-tools');bar.append(element(doc,'span','df-cell-title'),element(doc,'small','df-save-state'),toggle,saveButton(cell));
          bar.release=()=>{};cell.node.prepend(bar);decorated.set(cell,bar);
        }
        const toggleBtn=bar.children[2];
        const isMd=cell.model.type==='markdown'&&'rendered' in cell;
        toggleBtn.hidden=!isMd;
        if(isMd){
          const rendered=!!cell.rendered;
          toggleBtn.title=rendered?'编辑说明':'完成并预览说明';
          toggleBtn.setAttribute('aria-label',toggleBtn.title);
          toggleBtn.querySelector('path')?.setAttribute('d',rendered?icons.edit:icons.check);
          toggleBtn.disabled=!writable()&&rendered;
        }
        bar.children[1].textContent=storage.status(cell.model);bar.lastChild.disabled=!writable();
        continue;
      }
      let bar=decorated.get(cell);
      if(!bar){
        bar=element(doc,'header','df-cell-tools');const name=element(doc,'span','df-cell-title');
        const toolBadge=element(doc,'button','df-cell-tool-badge');toolBadge.type='button';toolBadge.hidden=true;
        toolBadge.onclick=async()=>{
          const names=detectCellTools(sourceOf(cell));
          if(!names.length||!openTool)return;
          await ensureTools();
          const match=names.map(findToolDef).find(Boolean);
          if(match)openTool(match);
        };
        const status=element(doc,'span','df-cell-status');status.setAttribute('role','status');
        const edit=icon(doc,'code','编辑代码',()=>{
          focusCell(cell);
          const fold=cell.model.outputs.length>0&&cell.node.dataset.dfFolded==='false';
          cell.node.dataset.dfFolded=String(fold);
          book.mode=fold?'command':'edit';
          if(!fold)cell.editor?.focus();
          schedulePaint();
        });
        const run=icon(doc,'run','运行卡片',async()=>{
          if(!permissions().analysis_execute)return;
          run.disabled=true;cell.node.querySelector('.df-run-error')?.remove();
          try{
            if(hasProjectPython&&!hasProjectPython())throw Error(NO_PYTHON_MSG);
            await panel.sessionContext.ready;
            if(!valid()||cell.isDisposed)return;
            if(!panel.sessionContext.session?.kernel){
              await panel.sessionContext.changeKernel({name:'python3'});
            }
            if(!valid()||cell.isDisposed)return;
            focusCell(cell);
            const ok=await app.commands.execute('notebook:run-cell',{widgetId:panel.id,activate:false});
            if(ok===undefined)throw Error('未能定位到这张卡片所在的 Notebook。');
            if(!cell.isDisposed&&cell.model.outputs.length)cell.node.dataset.dfFolded='true';
          }catch(error){
            if(!cell.isDisposed){
              const warning=element(doc,'p','df-run-error',error.message||'运行失败');
              warning.setAttribute('role','status');cell.node.querySelector('.df-run-error')?.remove();bar.after(warning);
            }
          }finally{run.disabled=!permissions().analysis_execute;schedulePaint();}
        });
        run.disabled=!permissions().analysis_execute;
        bar.append(name,toolBadge,status,edit,run,element(doc,'small','df-save-state'),saveButton(cell));
        const viewport=cell.outputArea.node;
        const grip=element(doc,'div','df-output-grip');grip.tabIndex=0;
        grip.setAttribute('role','separator');grip.setAttribute('aria-orientation','horizontal');
        grip.setAttribute('aria-label','调整结果区高度');grip.title='拖动调整高度，双击恢复自动高度';
        const maximum=()=>Math.max(120,Math.round(win.innerHeight*.85));
        function height(px){
          if(px===null)viewport.style.removeProperty('--df-output-height');
          else viewport.style.setProperty('--df-output-height',Math.max(48,Math.min(maximum(),Math.round(px)))+'px');
        }
        let drag=null;
        grip.onpointerdown=event=>{
          if(event.button!==0||!event.isPrimary)return;
          event.preventDefault();event.stopPropagation();grip.focus();
          drag={y:event.clientY,height:viewport.getBoundingClientRect().height};
          grip.setPointerCapture(event.pointerId);
        };
        grip.onpointermove=event=>{if(drag)height(drag.height+event.clientY-drag.y);};
        grip.onlostpointercapture=()=>{drag=null;};
        grip.ondblclick=()=>height(null);
        resizeKeys.set(grip,event=>{
          if(!['ArrowUp','ArrowDown','Home'].includes(event.key))return;
          event.preventDefault();event.stopPropagation();
          height(event.key==='Home'?null:viewport.getBoundingClientRect().height+(event.key==='ArrowUp'?-24:24));
        });
        const size=new win.ResizeObserver(()=>{
          grip.setAttribute('aria-valuemin','48');grip.setAttribute('aria-valuemax',String(maximum()));
          grip.setAttribute('aria-valuenow',String(Math.max(48,Math.round(viewport.getBoundingClientRect().height))));
        });
        size.observe(viewport);cell.node.append(grip);
        bar.release=()=>{size.disconnect();height(null);grip.remove();};
        cell.model.stateChanged.connect(onExecution);
        cell.node.prepend(bar);decorated.set(cell,bar);
        cell.node.dataset.dfFolded=String(cell.model.outputs.length>0&&!cell.model.getMetadata('demiflow_card_needs_run'));
      }
      if(bar.parentNode!==cell.node)cell.node.prepend(bar);
      const expanded=cell.node.dataset.dfFolded==='false';
      const source=sourceOf(cell);
      const toolBadge=bar.children[1];
      const usedTools=detectCellTools(source);
      if(usedTools.length){
        if(!toolDefs&&loadTools)ensureTools();
        const labels=usedTools.map(sym=>{const def=findToolDef(sym);return def?.title||sym;});
        toolBadge.textContent='工具 · '+labels.slice(0,2).join('、')+(labels.length>2?' 等'+labels.length+'项':'');
        toolBadge.title='此卡片已调用数据工具：'+labels.join('、')+'（点击查看说明与源码）';
        toolBadge.hidden=false;
      }else{
        toolBadge.hidden=true;
      }
      const status=bar.children[2];
      const state=cell.model.getMetadata('demiflow_card_needs_run')?'代码已更新 · 待运行':'';
      if(status.textContent!==state)status.textContent=state;
      const edit=bar.children[3],label=expanded&&cell.model.outputs.length?'收起代码':'编辑代码';
      edit.setAttribute('aria-expanded',String(expanded));edit.setAttribute('aria-label',label);edit.title=label;
      bar.children[5].textContent=storage.status(cell.model);bar.lastChild.disabled=!writable();
      bar.firstChild.textContent=cell.model.getMetadata('demiflow_card_title')||(source.startsWith('# ')?source.slice(2,98).split('\n')[0]:'');
    }
  }
  function schedulePaint(){if(!paintFrame)paintFrame=win.requestAnimationFrame(decorate);}
  const observer=new win.MutationObserver(records=>{
    if(records.some(r=>[...r.addedNodes].some(n=>n.nodeType===1&&(n.matches('.jp-CodeCell')||n.querySelector('.jp-CodeCell')))))schedulePaint();
  });
  const outputObserver=new win.MutationObserver(records=>{
    for(const record of records)for(const node of record.addedNodes)
      if(node.nodeType===1)renderTables(node);
  });
  outputObserver.observe(book.node,{subtree:true,childList:true});renderTables(book.node);
  observer.observe(book.node,{subtree:true,childList:true});
  decorate();
  return {dispose(){
    storage.persistDrafts();storage.changes.removeEventListener('change',schedulePaint);
    win.removeEventListener('keydown',saveShortcut,true);window.removeEventListener('keydown',saveShortcut,true);
    dead=true;outputObserver.disconnect();book.node.querySelectorAll('.df-dataframe-view').forEach(view=>view.remove());observer.disconnect();win.cancelAnimationFrame(paintFrame);
    win.removeEventListener('keydown',onResizeKey,true);for(const [cell,bar] of decorated){cell.model.stateChanged.disconnect(onExecution);bar.release();bar.remove();}addMd.remove();add.remove();
  }};
}
