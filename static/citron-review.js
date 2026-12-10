document.addEventListener('submit', async (event) => {
  const form = event.target;
  if (!form.matches('[data-citron-form]')) return;
  event.preventDefault();
  const button = form.querySelector('button[type="submit"]');
  if (!button || button.disabled) return;

  const card = form.closest('[data-citron-card]');
  const feedback = card.querySelector('[data-citron-request-error]');
  const label = button.textContent;
  feedback.hidden = true;
  button.disabled = true;
  button.textContent = 'Creating draft…';
  form.setAttribute('aria-busy', 'true');

  try {
    const response = await fetch(form.action, { method: 'POST', body: new FormData(form), redirect: 'error' });
    const rendered = new DOMParser().parseFromString(await response.text(), 'text/html');
    const updatedCard = rendered.querySelector('[data-citron-card]');
    if (!updatedCard) throw new Error('Missing invoice review card');
    card.replaceWith(updatedCard);
    updatedCard.querySelector('[data-citron-feedback]')?.focus();
  } catch {
    feedback.textContent = 'Could not confirm this draft. Check your connection and sign-in, then retry this invoice.';
    feedback.hidden = false;
    feedback.focus();
  } finally {
    button.disabled = false;
    button.textContent = label;
    form.removeAttribute('aria-busy');
  }
});
