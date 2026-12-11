(function () {
    'use strict';

    document.querySelectorAll('[data-demo-tab]').forEach(button => {
        button.addEventListener('click', () => {
            const name = button.dataset.demoTab;
            document.querySelectorAll('[data-demo-tab]').forEach(tab => {
                const active = tab.dataset.demoTab === name;
                tab.classList.toggle('active', active);
                tab.setAttribute('aria-pressed', String(active));
            });
            document.querySelectorAll('[data-demo-panel]').forEach(panel => {
                panel.hidden = panel.dataset.demoPanel !== name;
            });
        });
    });

    const modal = document.querySelector('[data-auth-modal]');
    const openButtons = document.querySelectorAll('[data-open-auth]');
    const closeButtons = document.querySelectorAll('[data-close-auth]');
    const tabButtons = document.querySelectorAll('[data-auth-tab]');
    const panels = document.querySelectorAll('[data-auth-panel]');

    function selectTab(tab) {
        const wanted = tab === 'register' ? 'register' : 'login';
        tabButtons.forEach((button) => button.classList.toggle('active', button.dataset.authTab === wanted));
        panels.forEach((panel) => panel.classList.toggle('active', panel.dataset.authPanel === wanted));
    }

    function openModal(tab) {
        if (!modal) return;
        selectTab(tab);
        modal.classList.add('open');
        modal.setAttribute('aria-hidden', 'false');
        document.body.classList.add('modal-open');
        window.setTimeout(() => {
            const field = modal.querySelector('[data-auth-panel].active input');
            if (field) field.focus();
        }, 30);
    }

    function closeModal() {
        if (!modal) return;
        modal.classList.remove('open');
        modal.setAttribute('aria-hidden', 'true');
        document.body.classList.remove('modal-open');
    }

    openButtons.forEach((button) => button.addEventListener('click', () => openModal(button.dataset.openAuth)));
    closeButtons.forEach((button) => button.addEventListener('click', closeModal));
    tabButtons.forEach((button) => button.addEventListener('click', () => selectTab(button.dataset.authTab)));
    document.addEventListener('keydown', (event) => {
        if (event.key === 'Escape') {
            closeModal();
            closeLightbox();
        }
    });


    const lightbox = document.querySelector('[data-lightbox]');
    const lightboxImage = document.querySelector('[data-lightbox-image]');
    const lightboxCaption = document.querySelector('[data-lightbox-caption]');
    const lightboxClose = document.querySelectorAll('[data-lightbox-close]');

    function openLightbox(src, alt, caption) {
        if (!lightbox || !lightboxImage) return;
        lightboxImage.src = src;
        lightboxImage.alt = alt || '';
        if (lightboxCaption) lightboxCaption.textContent = caption || alt || '';
        lightbox.classList.add('open');
        lightbox.setAttribute('aria-hidden', 'false');
        document.body.classList.add('modal-open');
    }

    function closeLightbox() {
        if (!lightbox || !lightboxImage) return;
        lightbox.classList.remove('open');
        lightbox.setAttribute('aria-hidden', 'true');
        lightboxImage.src = '';
        document.body.classList.remove('modal-open');
    }

    lightboxClose.forEach((button) => button.addEventListener('click', closeLightbox));

    document.querySelectorAll('.shot-image-frame img').forEach((img) => {
        img.addEventListener('click', () => {
            const card = img.closest('.shot-placeholder');
            const strong = card ? card.querySelector('.shot-caption strong') : null;
            const small = card ? card.querySelector('.shot-caption span') : null;
            const caption = [strong ? strong.textContent : '', small ? small.textContent : ''].filter(Boolean).join(' — ');
            openLightbox(img.currentSrc || img.src, img.alt, caption);
        });
    });

    if (window.NODALOGIC_LANDING && window.NODALOGIC_LANDING.openAuth) {
        openModal(window.NODALOGIC_LANDING.authTab || 'login');
    }

    document.querySelectorAll('[data-slider]').forEach((slider) => {
        const slides = Array.from(slider.querySelectorAll('.shot-placeholder'));
        const dotsWrap = slider.querySelector('[data-slider-dots]');
        const prev = slider.querySelector('[data-slider-prev]');
        const next = slider.querySelector('[data-slider-next]');
        if (!slides.length) return;
        let index = 0;

        const dots = slides.map((_, dotIndex) => {
            const dot = document.createElement('button');
            dot.type = 'button';
            dot.setAttribute('aria-label', 'Slide ' + (dotIndex + 1));
            dot.addEventListener('click', () => show(dotIndex));
            dotsWrap.appendChild(dot);
            return dot;
        });

        function show(nextIndex) {
            index = (nextIndex + slides.length) % slides.length;
            slides.forEach((slide, slideIndex) => slide.classList.toggle('active', slideIndex === index));
            dots.forEach((dot, dotIndex) => dot.classList.toggle('active', dotIndex === index));
        }

        if (prev) prev.addEventListener('click', () => show(index - 1));
        if (next) next.addEventListener('click', () => show(index + 1));
        show(0);
    });
})();
