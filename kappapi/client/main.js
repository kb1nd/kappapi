import rewriter from "rw.js";
class kappa {
  async db() {
    return new Promise((resolve, reject) => {
      const req = indexedDB.open(this.config.dbName, 1);
      req.onupgradeneeded = (event) => {
        const db = event.target.result;
        let objectStores = ["HISTORY", "COOKIES", "LOCALSTORAGE", "INDEXEDDB"];
        objectStores.forEach((objectStore) => {
          if (!db.objectStoreNames.contains(objectStore)) {
            db.createObjectStore(objectStore, {
              keyPath: "id",
              autoIncrement: true,
            });
          }
        });
      };
      req.onsuccess = (event) => {
        const db = event.target.result;
        db.onversionchange = () => {
          db.close();
          window.location.reload();
        };
        resolve(db);
      };
      req.onerror = () => {
        reject(req.error);
      };
    });
  }
  async conn(operation, event) {
    switch (operation) {
      case "INIT": {
        switch (this.protocol) {
          case "WS": {
            const ws = new WebSocket(event.url);
            ws.binaryType = "arraybuffer";
            return ws;
          }
          default:
            return;
        }
      }
      case "REQUEST": {
        let pushHistory = () =>
          this.db().then((db) => {
            const transaction = db.transaction("HISTORY", "readwrite");
            const store = transaction.objectStore("HISTORY");
            store.add({
              url: event.url,
              date: new Date(),
            });
          });
        switch (this.protocol) {
          case "WS": {
            this.ws.send({
              method: event.method,
              url: event.url,
            });
            this.ws.onmessage = (e) => {
              pushHistory();
              return e.data;
            };
            this.ws.onerror = (e) => {
              console.error(e);
            };
          }
          case "HTTP": {
            fetch(event.url, {
              method: event.method,
              headers: event.headers,
              body: event.body,
            })
              .then((res) => {
                pushHistory();
                return res;
              })
              .catch((err) => {
                console.error(err);
              });
          }
        }
      }
    }
  }
  async stream(iframe, url) {
    if (document.querySelector(iframe).tagName === "IFRAME") {
      this.conn("REQUEST", {
        url: /^https?:\/\//i.test(input.trim())
          ? "https://example.com"
          : new URL(`https://${url}`).href,
        method: "GET",
      }).then((res) => {
        const pageHolder =
          document.querySelector(iframe).contentWindow.document;
        let html = res;
        pageHolder.open();
        pageHolder.write(html);
        pageHolder.close();
      });
    } else
      console.error(
        "HTML object not compatible with streaming. Only iframes is supported.",
      );
  }
  getDb(objectStore) {
    if (objectStore === "COOKIES" || "LOCALSTORAGE" || "INDEXEDDB" || "HISTORY")
      this.db().then((db) => {
        const transaction = db.transaction(objectStore, "readOnly");
        const store = transaction.objectStore(objectStore);
        const req = store.getAll();
        req.onsuccess = () => {
          return req.result;
        };
        req.onerror = () => {
          return req.error;
        };
      });
  }
  properties(
    input = {
      rejectTime: 80000,
      dbName: "$kappa.db",
    },
  ) {
    this.config = input;
  }
  constructor(url) {
    this.protocol = url.contains("ws") ? "WS" : "HTTP";
    this.url = url;
  }
  then(resolve, reject) {
    setTimeout(() => reject(), this.config.rejectTime);
    this.conn("INIT").then((ws) => {
      if (this.protocol === "WS") {
        ws.onopen = () => resolve();
        ws.onerror = () => reject();
        this.ws = ws;
      } else {
        resolve();
      }
    });
  }
}
/*
const browser = await new kappa("laviq.onrender.com:1000")
let history = browser.getDb("HISTORY")
browser.properties({
  rejectTime: 80000,
  dbName: "$kappa.db",
})
browser.stream("#pageholder","https://")
g>D436<GCnupAU@x
*/
