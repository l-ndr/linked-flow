// Keep the first example readable without JavaScript. All three are fictional.
const events = [...document.querySelectorAll('.event')];
const examples = [
  [
    ['Customer', '“The shoes are too small. Do you have a size 9?”'],
    ['Support', '“I checked the warehouse. We have one pair left in your size.”'],
    ['Fork here', 'Keep the stock check in both conversations and try two different replies.'],
    ['Original · Support', '“We can refund your original payment when you return the shoes.”'],
    ['Original · Customer', '“Thanks. I’ll take the refund.”'],
    ['Fork · Support', '“I can reserve the last pair and send a prepaid return label. Would that work?”'],
    ['Fork · Customer', '“Yes, please send the size 9.”'],
  ].map(([speaker, text], i) => [
    events[i].textContent.trim(), events[i].querySelector('use').getAttribute('href'), speaker, text,
  ]),
  [
    ['Launch date', '#calendar', 'Mia', '“Can we still release the app in June?”'],
    ['QA update', '#list', 'Lee', '“Everything is ready except offline mode. Testing will take three more weeks.”'],
    ['Fork here', '#branch', 'Fork here', 'Keep the transcript through Lee’s update and draft two possible plans.'],
    ['Ship in June', '#calendar', 'Original · Mia', '“Let’s keep our June date and release offline mode separately.”'],
    ['Smaller scope', '#list', 'Original · Lee', '“I’ll move offline mode into the next release.”'],
    ['Wait until July', '#clock', 'Fork · Mia', '“What if we give testing three more weeks?”'],
    ['Full release', '#check', 'Fork · Lee', '“Then we can include offline mode at launch.”'],
  ],
  [
    ['Payment bug', '#message', 'User', '“Why did checkout charge the same customer twice?”'],
    ['Read logs', '#terminal', 'Tool result', 'The payment succeeded, but the client timed out and sent the request again.'],
    ['Fork here', '#branch', 'Fork here', 'Both sessions share the prompt and logs. Try another fix without repeating the investigation.'],
    ['Wait longer', '#clock', 'Original · Agent', 'Wait 15 seconds before retrying the payment.'],
    ['Two charges', '#card', 'Original · Test', 'A lost response still triggers a retry. The server charges the customer twice.'],
    ['Reuse a key', '#key', 'Fork · Agent', 'Send the same idempotency key on every retry of this payment.'],
    ['One charge', '#check', 'Fork · Test', 'The server recognizes the retry and returns the first receipt.'],
  ],
];
let steps = examples[0];
const choices = document.querySelectorAll('.cases button');
choices.forEach((choice, i) => {
  choice.addEventListener('click', () => {
    choices.forEach(button => button.setAttribute('aria-pressed', String(button === choice)));
    steps = examples[i];
    events.forEach((event, index) => {
      const [label, icon] = steps[index];
      event.lastChild.textContent = label;
      event.querySelector('use').setAttribute('href', icon);
    });
  });
});
const detail = document.querySelector('#detail');
let current;
function dismiss() {
  current?.setAttribute('aria-expanded', 'false');
  current = null;
  detail.hidden = true;
}
function position() {
  if (!current) return;
  const x = current.offsetLeft;
  const y = current.offsetTop;
  const gap = current.firstElementChild.offsetHeight / 2;
  const right = current.parentElement.clientWidth - detail.offsetWidth;
  detail.style.left = Math.max(0, Math.min(right, x - detail.offsetWidth / 2)) + 'px';
  const above = y - gap - detail.offsetHeight - 10;
  const room = current.getBoundingClientRect().top;
  detail.style.top = (room < detail.offsetHeight + 16 ? y - gap + current.offsetHeight + 10 : above) + 'px';
}
events.forEach((event, i) => {
  event.addEventListener('click', () => {
    const wasOpen = current === event;
    dismiss();
    if (wasOpen) return;
    current = event;
    detail.hidden = false;
    const [, , speaker, text] = steps[i];
    detail.querySelector('strong').textContent = speaker;
    detail.querySelector('p').textContent = text;
    event.setAttribute('aria-expanded', 'true');
    position();
  });
});
window.addEventListener('resize', position);
document.addEventListener('focusin', ({target}) => {
  if (current && target !== current && !detail.contains(target)) dismiss();
});
detail.querySelector('button').addEventListener('click', () => {
  current?.focus();
  dismiss();
});
const menu = document.querySelector('#menu-button');
function toggleMenu(open) {
  menu.setAttribute('aria-expanded', String(open));
  menu.querySelector('use').setAttribute('href', open ? '#close' : '#menu');
}
menu.addEventListener('click', () => toggleMenu(menu.getAttribute('aria-expanded') !== 'true'));
document.addEventListener('click', ({target}) => {
  if (!target.closest('#detail,.event')) dismiss();
  if (!menu.contains(target)) toggleMenu(false);
});
document.addEventListener('keydown', (e) => {
  if (e.key !== 'Escape') return;
  if (menu.getAttribute('aria-expanded') === 'true') menu.focus();
  if (detail.contains(document.activeElement)) current?.focus();
  toggleMenu(false);
  dismiss();
});
const forks = document.querySelector('#forks');
function compare() {
  const n = forks.valueAsNumber;
  const shared = 1000 + 10 * n;
  const copied = shared + 1000 * n;
  forks.style.setProperty('--progress', (100 * (n - forks.min) / (forks.max - forks.min)) + '%');
  document.querySelector('#count').value = n;
  document.querySelector('#shared').textContent = shared.toLocaleString('en-US');
  document.querySelector('#copied').textContent = copied.toLocaleString('en-US');
  document.querySelector('.comparison').style.setProperty('--share', (100 * shared / copied) + '%');
}
forks.disabled = false;
forks.addEventListener('input', compare);
compare();

document.querySelectorAll('.snippet').forEach(snippet => {
  const copy = snippet.querySelector('button');
  const code = snippet.querySelector('code');
  let timer;
  copy.addEventListener('click', async () => {
    const label = copy.querySelector('span');
    try {
      await navigator.clipboard.writeText(code.textContent);
      label.textContent = 'Copied';
    } catch {
      const range = document.createRange();
      range.selectNodeContents(code);
      window.getSelection().removeAllRanges();
      window.getSelection().addRange(range);
      label.textContent = 'Selected';
    }
    clearTimeout(timer);
    timer = setTimeout(() => label.textContent = 'Copy', 2200);
  });
});
document.documentElement.classList.add('enhanced');
