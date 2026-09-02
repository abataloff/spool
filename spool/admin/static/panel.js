// Автообновление блоков с data-refresh: 12 строк вместо внешней библиотеки.
// Тянуть бандл в репозиторий ради одного периодического запроса не стоит -
// страницы и без скрипта полностью работоспособны, обновляются только реже.
//
// Отдельным файлом, а не блоком <script> в base.html: единственный способ
// закрыть панель политикой script-src 'self' - не иметь инлайновых скриптов
// вовсе. 'unsafe-inline' сделал бы заголовок декоративным, а nonce пришлось бы
// протаскивать в каждый ответ ради одного и того же куска кода.
document.querySelectorAll("[data-refresh]").forEach((node) => {
  const url = node.getAttribute("data-refresh");
  const seconds = Number(node.getAttribute("data-refresh-seconds") || 10);
  setInterval(async () => {
    if (document.hidden) return;  // вкладка в фоне - не греем базу
    try {
      const response = await fetch(url, {headers: {"X-Requested-With": "fetch"}});
      if (response.ok) node.innerHTML = await response.text();
    } catch (error) {
      // Сеть моргнула - молча ждём следующего тика, страница остаётся прежней.
    }
  }, seconds * 1000);
});
