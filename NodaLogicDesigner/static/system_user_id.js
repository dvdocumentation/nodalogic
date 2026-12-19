document.querySelectorAll('[data-copy-system-user-id]').forEach(button => {
    const original = button.innerHTML;
    let resetTimer;
    button.addEventListener('click', async () => {
        const code = button.closest('[data-system-user-id]').querySelector('[data-system-user-id-value]');
        const value = code.textContent;
        let copied = false;
        try {
            await navigator.clipboard.writeText(value);
            copied = true;
        } catch (_) {
            const input = document.createElement('textarea');
            input.value = value;
            input.style.position = 'fixed';
            input.style.opacity = '0';
            input.readOnly = true;
            document.body.appendChild(input);
            try {
                input.select();
                copied = document.execCommand('copy');
            } catch (_) {
                copied = false;
            } finally {
                input.remove();
            }
        }
        if (!copied) {
            const range = document.createRange();
            range.selectNodeContents(code);
            const selection = window.getSelection();
            selection.removeAllRanges();
            selection.addRange(range);
            return;
        }
        clearTimeout(resetTimer);
        button.textContent = button.dataset.copiedLabel;
        resetTimer = setTimeout(() => { button.innerHTML = original; }, 1200);
    });
});
