'use strict';

const express = require('express');
const dotenv  = require('dotenv');
const path    = require('path');

dotenv.config();

if (!process.env.OPENAI_API_KEY) {
    console.error('\n[ERRO] OPENAI_API_KEY não configurada. Configure o arquivo .env\n');
    process.exit(1);
}

const app  = express();
const PORT = process.env.PORT || 3000;

app.use(express.json({ limit: '10mb' }));
app.use(express.urlencoded({ extended: true }));
app.use(express.static(path.join(__dirname, 'public')));

// Rotas do Performance Lab (k6 + IA + SSE)
const setupPerformanceRoutes = require('./performance-routes');
setupPerformanceRoutes(app);

app.listen(PORT, () => {
    console.log(`\nPerformance Tester AI rodando em http://localhost:${PORT}\n`);
    console.log('Requisito: k6 instalado e no PATH do sistema.');
    console.log('Instalação do k6: https://grafana.com/docs/k6/latest/set-up/install-k6/\n');
});
