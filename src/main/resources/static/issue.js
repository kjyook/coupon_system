const form = document.querySelector("form");
const panel = document.querySelector("section");
const storageKey = "coupon.issue.receipt.v1";
const outcomes = {
  ISSUED: "쿠폰이 발급되었습니다.",
  DUPLICATE: "이미 발급받은 쿠폰입니다.",
  CLOSED: "마감된 행사입니다.",
  NOT_OPEN: "신청할 수 있는 기간이 아닙니다.",
  NOT_FOUND: "행사를 찾을 수 없습니다.",
  REJECTED: "확인 결과 발급하지 못했습니다."
};
let active = JSON.parse(sessionStorage.getItem(storageKey) || "null");
let busy = false;

function save(request) {
  active = request;
  sessionStorage.setItem(storageKey, JSON.stringify(request));
}

function show(title, detail) {
  panel.hidden = false;
  document.querySelector("#status").textContent = title;
  document.querySelector("#detail").textContent = detail;
}

function lock(value) {
  busy = value;
  for (const element of form.elements) element.disabled = value;
}

function showResult(request, result) {
  save({ ...request, done: true, result });
  const waitingForEarlier = result.status === "DUPLICATE" && !result.issuedCouponId;
  show(waitingForEarlier ? "먼저 낸 신청을 처리하고 있습니다." : outcomes[result.status], result.status === "ISSUED"
    ? "발급 번호 " + result.issuedCouponId + " · 접수 번호 " + request.id
    : "접수 번호 " + request.id);
  lock(false);
}

async function poll(request) {
  lock(true);
  let delay = 1000;
  while (true) {
    try {
      const response = await fetch("/api/coupons/" + request.coupon + "/issue-requests/" + request.id,
        { headers: { "X-User-Id": request.user }, cache: "no-store" });
      if (!response.ok) throw new Error();
      const result = (await response.json()).data;
      if (outcomes[result.status]) return showResult(request, result);
      if (result.status === "HELD") {
        show("처리가 지연되고 있습니다.", "신청 순서에 따른 쿠폰 한 장을 보류해 두었습니다. 접수 번호 " + request.id);
      } else {
        show("접수 완료 · 결과를 기다리는 중입니다.", "접수 번호 " + request.id);
      }
      delay = Math.min(delay + 500, 5000);
    } catch {
      show("결과를 다시 확인하고 있습니다.", "접수 번호 " + request.id);
      delay = Math.min(delay * 2, 10000);
    }
    await new Promise(resolve => setTimeout(resolve, delay));
  }
}

form.addEventListener("submit", async event => {
  event.preventDefault();
  if (busy) return;
  const coupon = form.elements.coupon.value;
  const user = form.elements.user.value;
  const retry = active && active.coupon === coupon && active.user === user && !active.done;
  const request = retry ? active : { coupon, user, id: crypto.randomUUID() };
  save(request);
  lock(true);
  try {
    const response = await fetch("/api/coupons/" + coupon + "/issue" + (retry ? "" : "?newOnly=true"), {
      method: "POST", headers: { "X-User-Id": user, "Idempotency-Key": request.id }
    });
    const payload = await response.json();
    if (response.status === 202) {
      save({ ...request, accepted: true });
      return poll(active);
    }
    if (response.ok && outcomes[payload.data.status]) return showResult(request, payload.data);
    if (response.status >= 500) throw new Error();
    save({ ...request, done: true, rejection: payload.message });
    show(payload.message, "");
  } catch {
    show("접수 확인이 지연되고 있습니다.", "다시 신청하면 같은 접수 번호를 사용합니다. " + request.id);
  }
  lock(false);
});

if (active) {
  form.elements.coupon.value = active.coupon;
  form.elements.user.value = active.user;
  if (active.result) showResult(active, active.result);
  else if (active.rejection) show(active.rejection, "");
  else if (active.accepted && !active.done) poll(active);
  else if (!active.done) show("접수 확인이 필요합니다.", "같은 접수 번호로 다시 신청할 수 있습니다. " + active.id);
}
