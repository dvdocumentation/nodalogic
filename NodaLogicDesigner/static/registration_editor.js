function attachRegistrationEditor(input) {
    if (!window.Prism?.languages.python || input.closest('.registration-editor')) return;
    const wrapper = document.createElement('span');
    wrapper.className = 'registration-editor d-block';
    const preview = document.createElement('pre');
    preview.className = 'registration-highlight language-python';
    preview.setAttribute('aria-hidden', 'true');
    const code = document.createElement('code');
    code.className = 'language-python';
    preview.append(code);
    input.before(wrapper);
    wrapper.append(preview, input);
    input.wrap = 'off';
    const scroll = () => {
        preview.scrollTop = input.scrollTop;
        preview.scrollLeft = input.scrollLeft;
    };
    const highlight = () => {
        code.innerHTML = Prism.highlight(input.value + '\n', Prism.languages.python, 'python');
        scroll();
    };
    input.addEventListener('input', highlight);
    input.addEventListener('scroll', scroll);
    highlight();
}

document.querySelectorAll('[data-registration-code]').forEach(attachRegistrationEditor);
