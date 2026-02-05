/*
╔════════════════════════════════════════════════════════════════════╗
║          PROXY SERVICE - LIGHTNING CAST INPE                        ║
║                   Node.js + Express                                 ║
╚════════════════════════════════════════════════════════════════════╝

SOLUÇÃO: API intermediária que baixa do INPE e serve ao app
- Cache de 10 minutos
- Retry automático
- Compressão gzip
- CORS habilitado
- Headers otimizados
*/

const express = require('express');
const axios = require('axios');
const cors = require('cors');
const compression = require('compression');

const app = express();
const PORT = process.env.PORT || 4000;

// Configurações
const INPE_URL = 'http://s0.cptec.inpe.br/nowcasting/NC/PREV/LC_BR/json/fcst/last_forecast.geojson';
const CACHE_DURATION = 10 * 60 * 1000; // 10 minutos em ms
const MAX_RETRIES = 5;
const RETRY_DELAY = 2000; // 2 segundos

// Cache em memória
let cachedData = null;
let cacheTimestamp = null;

// ═══════════════════════════════════════════════════════════════════
// HELPER: Formata timestamp para logs
// ═══════════════════════════════════════════════════════════════════
function getTimestamp() {
  const now = new Date();
  const date = now.toLocaleDateString('pt-BR');
  const time = now.toLocaleTimeString('pt-BR');
  return `[${date} ${time}]`;
}

// Middlewares
app.use(cors()); // Permite requisições do app Flutter
app.use(compression()); // Compressão gzip
app.use(express.json());

// ═══════════════════════════════════════════════════════════════════
// FUNÇÃO PRINCIPAL: Baixa do INPE com retry robusto
// ═══════════════════════════════════════════════════════════════════
async function fetchFromINPE(attempt = 1) {
  try {
    console.log(`${getTimestamp()} 📡 [Tentativa ${attempt}/${MAX_RETRIES}] Baixando do INPE...`);

    const response = await axios.get(INPE_URL, {
      timeout: 60000, // 60 segundos
      headers: {
        'Accept': 'application/json',
        'User-Agent': 'SOS-Chuva-Proxy/1.0',
      },
      // IMPORTANTE: Recebe em chunks para arquivos grandes
      responseType: 'json',
      maxContentLength: 10 * 1024 * 1024, // 10MB max
      maxBodyLength: 10 * 1024 * 1024,
      decompress: true,
    });

    console.log(`${getTimestamp()} ✅ Dados carregados com sucesso do INPE!`);
    console.log(`${getTimestamp()} 📦 Tamanho: ${JSON.stringify(response.data).length} bytes`);

    return response.data;

  } catch (error) {
    console.error(`${getTimestamp()} ❌ Erro na tentativa ${attempt}:`, error.message);

    if (attempt < MAX_RETRIES) {
      const delay = RETRY_DELAY * attempt; // Delay progressivo
      console.log(`${getTimestamp()} ⏱️ Aguardando ${delay}ms antes de tentar novamente...`);
      await new Promise(resolve => setTimeout(resolve, delay));
      return fetchFromINPE(attempt + 1);
    }

    throw error;
  }
}

// ═══════════════════════════════════════════════════════════════════
// ENDPOINT PRINCIPAL: /api/lightning-cast
// ═══════════════════════════════════════════════════════════════════
app.get('/api/lightning-cast', async (req, res) => {
  try {
    const now = Date.now();

    // Verifica se tem cache válido
    if (cachedData && cacheTimestamp && (now - cacheTimestamp < CACHE_DURATION)) {
      const cacheAge = Math.floor((now - cacheTimestamp) / 1000);
      console.log(`${getTimestamp()} ✨ Usando cache (idade: ${cacheAge}s)`);
      
      return res.json({
        success: true,
        cached: true,
        cacheAge: cacheAge,
        data: cachedData,
        timestamp: new Date().toISOString(),
      });
    }

    // Cache expirado ou inexistente - baixa novamente
    console.log(`${getTimestamp()} 🔄 Cache expirado. Baixando dados atualizados...`);
    
    const data = await fetchFromINPE();

    // Atualiza cache
    cachedData = data;
    cacheTimestamp = now;

    res.json({
      success: true,
      cached: false,
      data: data,
      timestamp: new Date().toISOString(),
    });

  } catch (error) {
    console.error(`${getTimestamp()} ❌ Erro ao processar requisição:`, error);

    // Se tiver cache antigo, usa como fallback
    if (cachedData) {
      console.log(`${getTimestamp()} ⚠️ Usando cache antigo como fallback...`);
      return res.json({
        success: true,
        cached: true,
        cacheAge: Math.floor((Date.now() - cacheTimestamp) / 1000),
        warning: 'Usando dados em cache. Falha ao atualizar.',
        data: cachedData,
        timestamp: new Date().toISOString(),
      });
    }

    // Sem cache - retorna erro
    res.status(503).json({
      success: false,
      error: 'Serviço temporariamente indisponível',
      message: error.message,
      timestamp: new Date().toISOString(),
    });
  }
});

// ═══════════════════════════════════════════════════════════════════
// ENDPOINT DE SAÚDE: /health
// ═══════════════════════════════════════════════════════════════════
app.get('/health', (req, res) => {
  const hasCache = cachedData !== null;
  const cacheAge = cacheTimestamp ? Math.floor((Date.now() - cacheTimestamp) / 1000) : null;

  res.json({
    status: 'ok',
    service: 'lightning-cast-proxy',
    hasCache: hasCache,
    cacheAge: cacheAge,
    timestamp: new Date().toISOString(),
  });
});

// ═══════════════════════════════════════════════════════════════════
// ENDPOINT RAIZ: /
// ═══════════════════════════════════════════════════════════════════
app.get('/', (req, res) => {
  res.json({
    service: 'Lightning Cast Proxy',
    version: '1.0.0',
    endpoints: {
      lightningCast: '/api/lightning-cast',
      health: '/health',
    },
    documentation: 'https://github.com/seu-repo/sos-chuva',
  });
});

// ═══════════════════════════════════════════════════════════════════
// INICIALIZAÇÃO
// ═══════════════════════════════════════════════════════════════════

// Carrega cache inicial ao iniciar
(async () => {
  try {
    console.log(`${getTimestamp()} 🚀 Iniciando servidor...`);
    console.log(`${getTimestamp()} 📥 Carregando cache inicial...`);
    
    cachedData = await fetchFromINPE();
    cacheTimestamp = Date.now();
    
    console.log(`${getTimestamp()} ✅ Cache inicial carregado!`);
  } catch (error) {
    console.warn(`${getTimestamp()} ⚠️ Falha ao carregar cache inicial:`, error.message);
    console.warn(`${getTimestamp()} ℹ️ Servidor continuará sem cache inicial`);
  }

  app.listen(PORT, () => {
    console.log(`${getTimestamp()} ✅ Servidor rodando na porta ${PORT}`);
    console.log(`${getTimestamp()} 🔗 http://localhost:${PORT}`);
    console.log(`${getTimestamp()} 📡 Endpoint: http://localhost:${PORT}/api/lightning-cast`);
  });
})();

// ═══════════════════════════════════════════════════════════════════
// TRATAMENTO DE ERROS GLOBAL
// ═══════════════════════════════════════════════════════════════════
process.on('unhandledRejection', (error) => {
  console.error(`${getTimestamp()} ❌ Unhandled Rejection:`, error);
});

process.on('uncaughtException', (error) => {
  console.error(`${getTimestamp()} ❌ Uncaught Exception:`, error);
  process.exit(1);
});

module.exports = app;