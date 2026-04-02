function replaceFilterButtonText() {
    document.querySelectorAll('button span').forEach(span => {
        const text = span.innerText.trim().toLowerCase();
        if (text.includes('apply filters')) span.innerText = 'Aplicar filtros';
        if (text.includes('clear all')) span.innerText = 'Limpar todos os filtros';
        if (text.includes('add/edit filters')) span.innerText = 'Adicionar filtros';
    });
}

// Observer
const observer = new MutationObserver(replaceFilterButtonText);

observer.observe(document.body, {
    childList: true,
    subtree: true,
    characterData: true,
});

// Rodar uma vez ao carregar a página
replaceFilterButtonText();