// Run with ego-browser nodejs on the isolated dashboard while its simulator is stopped.
const task = await taskSpace("PID dashboard recovery");
const page = task.page("p1");
try {
  await page.goto((process.env.DASHBOARD_URL || "http://127.0.0.1:5186") + "/?days=all");
  const original = await page.evaluate(() => {
    window.originalFetch = window.fetch;
    window.fetch = async () => new Response("", { status: 503 });
    return document.querySelector("#ringkasan").textContent;
  });
  await page.waitForFunction(() => document.querySelector("#refresh-status")?.textContent.includes("Gagal"), undefined, {timeout: 9000});
  if (original !== await page.evaluate(() => document.querySelector("#ringkasan").textContent)) throw Error("Last snapshot lost");
  await page.evaluate(() => {window.fetch = window.originalFetch;});
  await page.waitForFunction(() => document.querySelector("#refresh-status")?.textContent.includes("Telemetri terhenti"), undefined, {timeout: 45000});
  console.log("PASS refresh failure, retained snapshot, recovery and stale telemetry");
} finally {
  await task.finish({keep: []});
}

