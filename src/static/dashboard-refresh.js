let refreshing = false;

async function refreshDashboard() {
  if (document.hidden || refreshing) return;
  refreshing = true;
  try {
    const response = await fetch(location.pathname + location.search, {
      cache: "no-store",
      signal: AbortSignal.timeout(12000),
    });
    if (!response.ok) throw new Error(String(response.status));
    const next = new DOMParser().parseFromString(await response.text(), "text/html");
    const subtitle = next.querySelector(".subtitle");
    if (document.hidden) return;
    const status = next.querySelector("#refresh-status");
    if (!subtitle || !status || next.querySelector(".alert-error")) throw new Error("Warehouse unavailable");

    const { scrollX, scrollY } = window;
    document.querySelector("main .alert-error")?.remove();
    for (const section of next.querySelectorAll("main > section[id]")) {
      const current = document.getElementById(section.id);
      if (current.isEqualNode(section)) continue;
      const offsets = Array.from(current.querySelectorAll(".table-wrap"), table => table.scrollLeft);
      current.replaceWith(section);
      section.querySelectorAll(".table-wrap").forEach((table, i) => {
        table.scrollLeft = offsets[i] || 0;
      });
    }
    document.querySelector(".subtitle").textContent = subtitle.textContent;
    const currentStatus = document.querySelector("#refresh-status");
    if (currentStatus.textContent !== status.textContent) currentStatus.textContent = status.textContent;
    window.scrollTo({ left: scrollX, top: scrollY, behavior: "instant" });
  } catch (error) {
    document.querySelector("#refresh-status").textContent = "Gagal memperbarui dashboard. Menampilkan data terakhir.";
  } finally {
    refreshing = false;
  }
}

setInterval(refreshDashboard, 3000);
document.addEventListener("visibilitychange", refreshDashboard);
