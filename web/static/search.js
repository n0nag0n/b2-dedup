(function () {
    var key = "si-search-per-page";
    var allowed = { "50": true, "100": true, "200": true };

    function storedSize() {
        try {
            var value = localStorage.getItem(key);
            return allowed[value] ? value : "";
        } catch (e) {
            return "";
        }
    }

    function remember(value) {
        if (!allowed[value]) return;
        try { localStorage.setItem(key, value); } catch (e) {}
    }

    var url = new URL(window.location.href);
    var current = url.searchParams.get("per_page") || "";
    var stored = storedSize();
    if (!current && stored && stored !== "50") {
        url.searchParams.set("per_page", stored);
        url.searchParams.delete("page");
        window.location.replace(url.toString());
        return;
    }
    if (current && allowed[current]) remember(current);

    document.querySelectorAll("select[data-page-size]").forEach(function (select) {
        select.addEventListener("change", function () {
            remember(select.value);
            if (select.form) select.form.submit();
        });
    });
})();
