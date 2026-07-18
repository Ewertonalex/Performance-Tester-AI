# Performance Tester AI

Ferramenta de testes de performance com **k6** e **narrador IA em tempo real** (OpenAI GPT-4o-mini).

## Funcionalidades

- **Wizard conversacional** — a IA guia você na configuração do teste passo a passo
- **Dois modos de teste:**
  - **Endpoint** — testa uma URL/API diretamente
  - **Fluxo (browser)** — simula navegação real com Chromium via k6/browser
- **4 tipos de teste:** Carga (load), Estresse (stress), Pico (spike), Resistência (soak)
- **Narrador IA ao vivo** — comentários inteligentes durante a execução
- **Análise automática** — IA analisa os resultados ao final
- **Salvar e re-executar** testes anteriores

---

## Requisitos

- **Node.js 18+**
- **k6 instalado** — [grafana.com/docs/k6/latest/set-up/install-k6](https://grafana.com/docs/k6/latest/set-up/install-k6/)
- Chave de API da [OpenAI](https://platform.openai.com/api-keys)

---

## Instalação

```bash
git clone https://github.com/Ewertonalex/Performance-Tester-AI.git
cd Performance-Tester-AI
npm install
cp .env.example .env
# Edite o .env e adicione sua OPENAI_API_KEY
npm start
```

Acesse: [http://localhost:3000](http://localhost:3000)

---

## Configuração do `.env`

| Variável | Obrigatório | Descrição |
|----------|-------------|-----------|
| `OPENAI_API_KEY` | ✅ Sim | Chave da API OpenAI |
| `PORT` | Opcional | Porta do servidor (padrão: `3000`) |

---

## Como instalar o k6

**Windows:**
```bash
winget install k6 --source winget
```

**macOS:**
```bash
brew install k6
```

**Linux:**
```bash
sudo gpg -k
sudo gpg --no-default-keyring --keyring /usr/share/keyrings/k6-archive-keyring.gpg --keyserver hkp://keyserver.ubuntu.com:80 --recv-keys C5AD17C747E3415A3642D57D77C6C491D6AC1D69
echo "deb [signed-by=/usr/share/keyrings/k6-archive-keyring.gpg] https://dl.k6.io/deb stable main" | sudo tee /etc/apt/sources.list.d/k6.list
sudo apt-get update
sudo apt-get install k6
```

---

## Estrutura do projeto

```
.
├── server.js               # Servidor Express
├── performance-routes.js   # Rotas da API + lógica k6 + IA
├── public/
│   ├── index.html          # Interface do Performance Lab
│   ├── css/                # Estilos
│   ├── js/                 # Scripts
│   └── branding/           # Logo
├── perf-tests/             # Gerado automaticamente
│   ├── scripts/            # Scripts k6 gerados
│   ├── results/            # Resultados NDJSON
│   └── saved/              # Testes salvos
├── .env.example
└── package.json
```
