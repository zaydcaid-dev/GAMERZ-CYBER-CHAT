# Gamerz Cyber Chat — CONNECT. CHAT. REPEAT.

Chat temps réel par salons à code 5 chiffres. Aucun compte : on crée un salon, on partage le code, on choisit un pseudo, on discute.

**Stack** : Node.js · Express · WebSocket (`ws`) · SQLite (`better-sqlite3`) · front HTML/CSS/JS pur.

## Lancer en local
```bash
npm install
npm start   # http://localhost:3000
```

## Protection
Limite de 5 messages / 6 s, 500 caractères max, anti-doublon, filtre de mots abusifs, 10 créations de salons / h / IP, taille de trame limitée, nettoyage des connexions mortes.

## Mise en ligne
GitHub Pages ne peut pas exécuter de serveur WebSocket. Pousse ce dépôt sur GitHub, puis déploie-le gratuitement sur **Render**, **Railway** ou **Fly.io** (commande de démarrage : `npm start`). Sur Render, ajoute un disque persistant et la variable `DB_PATH=/data/chat.db` pour conserver l'historique.
