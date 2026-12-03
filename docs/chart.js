"use strict";
const data = window.GRID_RESULTS;
const fuel = document.querySelector("#fuel");
const period = document.querySelector("#period");
for (const name of Object.keys(data.regression).filter(name => name !== "Overall").sort()) {
  fuel.add(new Option(name, name));
}
fuel.value = "Wind";
const number = new Intl.NumberFormat("en-US", {maximumFractionDigits:0});
const ns = "http://www.w3.org/2000/svg";
function add(parent, name, props, content) {
  const el = document.createElementNS(ns, name);
  for (const [key,val] of Object.entries(props)) el.setAttribute(key,val);
  if (content !== undefined) el.textContent = content;
  parent.append(el);
  return el;
}
function render() {
  const rows = data.daily.filter(r => r.fuel === fuel.value && r.date.startsWith(period.value));
  const plot = document.querySelector("#plot");
  plot.replaceChildren();
  const width = Math.max(270,Math.round(plot.getBoundingClientRect().width));
  const height = width < 540 ? 222 : 280;
  const left = width < 540 ? 50 : 65, right = width-12, top = 14, bottom = height-33;
  const svg = add(plot,"svg",{viewBox:[0,0,width,height].join(" "),role:"img","aria-label":fuel.value+" observed and modeled daily generation. Exact values follow in the table."});
  const values = rows.flatMap(r=>[r.actual,r.model]);
  const low = Math.min(0,...values), high=Math.max(0,...values);
  const roughStep=(high-low || 1)/4;
  const power=10**Math.floor(Math.log10(roughStep));
  const step=([1,2,2.5,5,10].find(n=>n*power>=roughStep)||10)*power;
  const min=Math.floor(low/step)*step, max=Math.ceil(high/step)*step;
  const x=i=>left+i*(right-left)/Math.max(1,rows.length-1);
  const y=v=>bottom-(v-min)*(bottom-top)/(max-min||1);
  function label(text,x,y,anchor){add(svg,"text",{x,y,"text-anchor":anchor,fill:"#405955","font-size":12},text);}
  for(let value=min;value<=max;value+=step){
    add(svg,"line",{x1:left,x2:right,y1:y(value),y2:y(value),stroke:"#d5ded5"});
    label(number.format(value),left-7,y(value)+4,"end");
  }
  for(const [field,color] of [["actual","#056a65"],["model","#a35618"]]){
    add(svg,"polyline",{points:rows.map((r,i)=>x(i)+","+y(r[field])).join(" "),fill:"none",stroke:color,"stroke-width":2.6,"stroke-dasharray":field==="model"?"7 4":"none","stroke-linejoin":"round"});
  }
  for(const i of [0,Math.floor(rows.length/2),rows.length-1]){
    const date=new Date(rows[i].date+"T12:00:00Z").toLocaleDateString("en-US",{month:"short",day:"numeric",timeZone:"UTC"});
    label(date,x(i),height-8,i===0?"start":i===rows.length-1?"end":"middle");
  }
  const score=data.regression[fuel.value];
  document.querySelector("#caption").textContent=fuel.value+" · "+rows.length+" daily averages shown. Full-quarter hourly MAE: "+number.format(score.model.mae)+" MWh for the model and "+number.format(score.baseline.mae)+" MWh for the baseline.";
  const tbody=document.querySelector("#values");
  tbody.replaceChildren();
  for(const r of rows){
    const tr=tbody.insertRow();
    for(const val of [r.date,number.format(r.actual),number.format(r.model),r.hours]) tr.insertCell().textContent=val;
  }
}
fuel.addEventListener("change",render);
period.addEventListener("change",render);
window.addEventListener("resize",render);
render();
