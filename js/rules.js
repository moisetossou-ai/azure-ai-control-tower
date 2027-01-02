// js/rules.js
// La sauvegarde officielle de la matrice SLA vers Cosmos DB est orchestrée dans js/main.js (#btn-save-rules).
export function initRules() {
  const defaults = {
    p3: { tol: 0, min: "15.00", fix: "500.00" },
    p2: { tol: 30, min: "5.00", fix: "150.00" },
    p1: { tol: 120, min: "1.50", fix: "50.00" },
    hitlThreshold: "300.00",
  };

  ["p3", "p2", "p1"].forEach((p) => {
    const tolEl = document.getElementById(`rule-tol-${p}`);
    const minEl = document.getElementById(`rule-min-${p}`);
    const fixEl = document.getElementById(`rule-fix-${p}`);
    if (tolEl && !tolEl.value) tolEl.value = defaults[p].tol;
    if (minEl && !minEl.value) minEl.value = defaults[p].min;
    if (fixEl && !fixEl.value) fixEl.value = defaults[p].fix;
  });

  const hitlEl = document.getElementById("rule-hitl-threshold");
  if (hitlEl && !hitlEl.value) hitlEl.value = defaults.hitlThreshold;
}
