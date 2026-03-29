Albu Robert Marian 322CC

Proiectul implementeaza un server web asincron (AWS - Async Web Server) pentru Linux, 
capabil sa serveasca fisiere statice si dinamice in mod eficient. Accentul principal 
este pus pe performanta, utilizand multiplexarea I/O si operatii de transfer de date 
care minimizeaza utilizarea procesorului.

Componente principale:

Multiplexare cu epoll
Serverul foloseste un model de tip event-driven bazat pe API-ul epoll. In loc sa creeze 
cate un thread pentru fiecare client, epoll permite monitorizarea a mii de conexiuni 
simultane intr-un singur fir de executie, notificand serverul doar atunci cand exista 
evenimente de citire sau scriere pe socket-uri.

Transfer de date Zero-Copy (sendfile)
Pentru fisierele din directorul "static", serverul utilizeaza apelul de sistem sendfile(2). 
Aceasta metoda evita copierea datelor intre kernel-space si user-space, trimitand continutul 
fisierului direct de pe disc catre placa de retea, ceea ce reduce drastic overhead-ul de memorie.

I/O Asincron (Linux AIO)
Pentru fisierele din directorul "dynamic", am implementat un mecanism de citire asincrona 
folosind libaio. Serverul trimite cereri de citire catre sistemul de operare prin io_submit 
si continua sa proceseze alte evenimente epoll in timp ce datele sunt incarcate. Cand citirea 
este gata, evenimentul este capturat si datele sunt trimise catre client.

Parser HTTP
Am utilizat biblioteca http-parser pentru a extrage calea resursei solicitate din cererile GET. 
Serverul analizeaza header-ele primite, determina tipul resursei (static sau dynamic) si genereaza 
raspunsuri HTTP standard (200 OK sau 404 Not Found), incluzand detalii precum data curenta si 
tipul serverului.
