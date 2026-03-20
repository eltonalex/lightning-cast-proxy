/*
╔════════════════════════════════════════════════════════════════════╗
║          PROXY SERVICE - LIGHTNING CAST INPE                        ║
║                   Node.js + Express                                 ║
╚════════════════════════════════════════════════════════════════════╝

SOLUÇÃO: API intermediária que baixa do INPE, descompacta e serve ao app
- Download do arquivo .gz comprimido
- Descompressão automática via zlib
- Suporte a redirects HTTP (301/302/307/308)
- Cache de 5 minutos
- Retry automático
- Compressão gzip na resposta
- CORS habilitado
- Headers otimizados
*/

const express = require('express');
const axios = require('axios');
const cors = require('cors');
const compression = require('compression');
const zlib = require('zlib');
const http = require('http');
const https = require('https');
const { promisify } = require('util');

const gunzip = promisify(zlib.gunzip);

const app = express();
const PORT = process.env.PORT || 4000;

// Configurações
const INPE_URL = 'http://s0.cptec.inpe.br/nowcasting/NC/PREV/LC_BR/json/fcst/last_forecast.gz';
const CACHE_DURATION = 5 * 60 * 1000; // 5 minutos em ms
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
app.use(compression()); // Compressão gzip na resposta
app.use(express.json());

// ═══════════════════════════════════════════════════════════════════
// FUNÇÃO AUXILIAR: Download robusto via http nativo (sem Axios)
// ═══════════════════════════════════════════════════════════════════

/**
 * Faz download do .gz do INPE usando http/https nativo do Node.js.
 *
 * Por que não Axios?
 * O servidor s0.cptec.inpe.br fecha conexões keep-alive em ~1.5MB.
 * O Axios interpreta esse fechamento TCP como "stream aborted" e lança erro,
 * mesmo quando todos os bytes já foram recebidos. Com http nativo +
 * Connection: close, cada requisição usa uma conexão TCP dedicada e
 * descartável — o servidor fecha normalmente após transferir tudo,
 * e o Node trata como 'end' limpo do stream.
 *
 * Suporte a redirects (301/302/307/308):
 * O módulo http nativo não segue redirects automaticamente.
 * Esta função relança a requisição para a URL do header Location
 * com até 5 níveis de redirect antes de rejeitar.
 */
function downloadGzBuffer(url, redirectCount = 0) {
  return new Promise((resolve, reject) => {
    if (redirectCount > 5) {
      return reject(new Error('Muitos redirects (>5). Abortando.'));
    }

    const parsedUrl = new URL(url);

    // ✅ Escolhe http ou https conforme o protocolo da URL do redirect
    const transport = parsedUrl.protocol === 'https:' ? https : http;

    const options = {
      hostname: parsedUrl.hostname,
      path: parsedUrl.pathname + parsedUrl.search,
      method: 'GET',
      headers: {
        'Accept': 'application/octet-stream, */*',
        'User-Agent': 'SOS-Chuva-Proxy/1.0',
        'Accept-Encoding': 'identity', // evita recompressão dupla do .gz
        'Connection': 'close',         // ✅ CRÍTICO: conexão TCP dedicada por req,
        // sem reutilização keep-alive que causa abort no servidor do INPE
      },
      timeout: 90000,
    };

    const req = transport.request(options, (res) => {
      // ✅ Segue redirects (301, 302, 307, 308)
      if ([301, 302, 307, 308].includes(res.statusCode)) {
        const location = res.headers['location'];
        if (!location) {
          return reject(new Error(`Redirect sem header Location (HTTP ${res.statusCode})`));
        }
        res.resume(); // drena a resposta para liberar memória
        // Resolve URL relativa caso necessário
        const nextUrl = location.startsWith('http')
          ? location
          : new URL(location, url).toString();
        console.log(`${getTimestamp()} 🔀 Redirect ${res.statusCode} → ${nextUrl}`);
        return resolve(downloadGzBuffer(nextUrl, redirectCount + 1));
      }

      if (res.statusCode !== 200) {
        res.resume(); // drena a resposta para liberar memória
        return reject(new Error(`HTTP ${res.statusCode}: ${res.statusMessage}`));
      }

      const contentLength = parseInt(res.headers['content-length'] || '0', 10);
      if (contentLength > 0) {
        console.log(`${getTimestamp()} 📦 Tamanho esperado: ${(contentLength / 1024 / 1024).toFixed(2)} MB`);
      }

      const chunks = [];
      let bytesReceived = 0;
      let lastLogHalf = 0;

      res.on('data', (chunk) => {
        chunks.push(chunk);
        bytesReceived += chunk.length;

        // Log de progresso a cada 512KB
        const currentHalf = Math.floor(bytesReceived / (512 * 1024));
        if (currentHalf > lastLogHalf) {
          lastLogHalf = currentHalf;
          console.log(`${getTimestamp()} ⬇️  Recebido: ${(bytesReceived / 1024 / 1024).toFixed(1)} MB`);
        }
      });

      res.on('end', () => {
        const buffer = Buffer.concat(chunks);
        console.log(`${getTimestamp()} ✅ Download completo: ${(buffer.length / 1024 / 1024).toFixed(2)} MB`);

        // Valida magic bytes do gzip (0x1F 0x8B)
        if (buffer.length < 2 || buffer[0] !== 0x1f || buffer[1] !== 0x8b) {
          return reject(new Error(
            `Arquivo não é um .gz válido ` +
            `(magic bytes: 0x${(buffer[0] || 0).toString(16).padStart(2, '0')} ` +
            `0x${(buffer[1] || 0).toString(16).padStart(2, '0')}). ` +
            `Possível página de erro HTML do servidor.`
          ));
        }

        resolve(buffer);
      });

      res.on('error', (err) => {
        reject(new Error(`Erro no stream de resposta: ${err.message}`));
      });
    });

    req.on('error', (err) => {
      reject(new Error(`Erro de conexão TCP: ${err.message}`));
    });

    req.on('timeout', () => {
      req.destroy();
      reject(new Error('Timeout de 90s excedido'));
    });

    req.end();
  });
}

// ═══════════════════════════════════════════════════════════════════
// FUNÇÃO PRINCIPAL: Baixa e descompacta do INPE com retry robusto
// ═══════════════════════════════════════════════════════════════════
async function fetchFromINPE(attempt = 1) {
  try {
    console.log(`${getTimestamp()} 📡 [Tentativa ${attempt}/${MAX_RETRIES}] Baixando .gz do INPE...`);

    const compressedBuffer = await downloadGzBuffer(INPE_URL);
    const compressedSize = compressedBuffer.length;
    console.log(`${getTimestamp()} 📦 Arquivo .gz: ${(compressedSize / 1024).toFixed(1)} KB`);

    // Descompacta o buffer gzip usando zlib nativo
    console.log(`${getTimestamp()} 🔓 Descompactando arquivo .gz...`);
    const decompressedBuffer = await gunzip(compressedBuffer);

    const decompressedSize = decompressedBuffer.length;
    console.log(`${getTimestamp()} 📂 Descompactado: ${(decompressedSize / 1024).toFixed(1)} KB (razão: ${(decompressedSize / compressedSize).toFixed(1)}x)`);

    // Converte buffer para string e faz parse do JSON
    const parsedData = JSON.parse(decompressedBuffer.toString('utf-8'));
    console.log(`${getTimestamp()} ✅ Dados carregados e descompactados com sucesso!`);

    return parsedData;

  } catch (error) {
    if (error instanceof SyntaxError) {
      console.error(`${getTimestamp()} ❌ Erro de parse JSON na tentativa ${attempt}:`, error.message);
    } else if (error.code === 'Z_DATA_ERROR' || error.code === 'Z_BUF_ERROR') {
      console.error(`${getTimestamp()} ❌ Erro de descompressão gzip na tentativa ${attempt}:`, error.message);
    } else {
      console.error(`${getTimestamp()} ❌ Erro de rede na tentativa ${attempt}:`, error.message);
    }

    if (attempt < MAX_RETRIES) {
      const delay = RETRY_DELAY * attempt;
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
    console.log(`${getTimestamp()} 🔄 Cache expirado. Baixando e descompactando dados atualizados...`);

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

    // Sem cache - retorna erro bruto completo
    res.status(503).json({
      success: false,
      error: 'Serviço temporariamente indisponível',
      raw: {
        message: error.message,
        name: error.name,
        code: error.code ?? null,
        stack: error.stack ?? null,
        // Detalhes HTTP do axios, se disponíveis
        httpStatus: error.response?.status ?? null,
        httpStatusText: error.response?.statusText ?? null,
        httpHeaders: error.response?.headers ?? null,
        requestUrl: error.config?.url ?? null,
        requestMethod: error.config?.method ?? null,
      },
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
    source: 'INPE .gz (descompactado)',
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
    version: '2.1.0',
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
    console.log(`${getTimestamp()} 📥 Carregando cache inicial (download + descompressão)...`);

    cachedData = await fetchFromINPE();
    cacheTimestamp = Date.now();

    console.log(`${getTimestamp()} ✅ Cache inicial carregado e descompactado!`);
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