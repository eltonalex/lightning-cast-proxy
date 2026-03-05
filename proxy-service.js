/*
╔════════════════════════════════════════════════════════════════════╗
║          PROXY SERVICE - LIGHTNING CAST INPE                        ║
║                   Node.js + Express                                 ║
╚════════════════════════════════════════════════════════════════════╝

SOLUÇÃO: API intermediária que baixa do INPE, descompacta e serve ao app
- Download do arquivo .gz comprimido
- Descompressão automática via zlib
- Cache de 10 minutos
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
const fs = require('fs');
const path = require('path');
const { promisify } = require('util');

const gunzip = promisify(zlib.gunzip);

const app = express();
const PORT = process.env.PORT || 4000;

// Configurações
const INPE_URL = 'http://s0.cptec.inpe.br/nowcasting/NC/PREV/LC_BR/json/fcst/last_forecast.gz';
const CACHE_DURATION = 3 * 60 * 1000; // 3 minutos em ms
const MAX_RETRIES = 5;
const RETRY_DELAY = 2000; // 2 segundos

// Diretório e arquivo de disco
const DATA_DIR = path.join(__dirname, 'data');
const GZ_FILE_PATH = path.join(DATA_DIR, 'last_forecast.gz');

// Garante que o diretório data/ existe ao iniciar
if (!fs.existsSync(DATA_DIR)) {
  fs.mkdirSync(DATA_DIR, { recursive: true });
  console.log(`[init] 📁 Diretório criado: ${DATA_DIR}`);
}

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
// FUNÇÃO AUXILIAR: Download do .gz direto para disco (stream → arquivo)
// ═══════════════════════════════════════════════════════════════════

/**
 * Baixa o .gz do INPE e salva em data/last_forecast.gz via stream.
 *
 * Vantagens do stream para disco vs buffer em memória:
 * - Não acumula o arquivo inteiro na heap do Node durante o download
 * - O .gz persiste em disco — funciona como cache entre reinicializações
 * - Em caso de abort parcial, o arquivo temporário é descartado (write atômico)
 *
 * Por que http nativo e não Axios?
 * O servidor s0.cptec.inpe.br fecha conexões keep-alive em ~1.5MB.
 * O Axios interpreta esse fechamento TCP como "stream aborted" mesmo com todos
 * os bytes já recebidos. Com http nativo + Connection: close, cada requisição
 * usa uma conexão TCP dedicada e descartável — o servidor fecha normalmente
 * após transferir tudo, e o Node trata como 'end' limpo do stream.
 */
function downloadGzToFile(url, destPath) {
  return new Promise((resolve, reject) => {
    const parsedUrl = new URL(url);

    // Arquivo temporário — só substitui o destino após download completo
    const tmpPath = destPath + '.tmp';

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

    const fileStream = fs.createWriteStream(tmpPath);
    let bytesReceived = 0;
    let lastLogMB = 0;

    const req = http.request(options, (res) => {
      if (res.statusCode !== 200) {
        res.resume();
        fileStream.destroy();
        fs.unlink(tmpPath, () => {});
        return reject(new Error(`HTTP ${res.statusCode}: ${res.statusMessage}`));
      }

      const contentLength = parseInt(res.headers['content-length'] || '0', 10);
      if (contentLength > 0) {
        console.log(`${getTimestamp()} 📦 Tamanho esperado: ${(contentLength / 1024 / 1024).toFixed(2)} MB`);
      }

      res.on('data', (chunk) => {
        bytesReceived += chunk.length;

        // Log de progresso a cada 512KB
        const currentHalf = Math.floor(bytesReceived / (512 * 1024));
        if (currentHalf > lastLogMB) {
          lastLogMB = currentHalf;
          console.log(`${getTimestamp()} ⬇️  Recebido: ${(bytesReceived / 1024 / 1024).toFixed(1)} MB`);
        }
      });

      // Pipe direto para o arquivo — sem acumular na memória
      res.pipe(fileStream);

      fileStream.on('finish', () => {
        // Valida magic bytes antes de promover o tmp para o arquivo final
        const fd = fs.openSync(tmpPath, 'r');
        const magicBuf = Buffer.alloc(2);
        fs.readSync(fd, magicBuf, 0, 2, 0);
        fs.closeSync(fd);

        if (magicBuf[0] !== 0x1f || magicBuf[1] !== 0x8b) {
          fs.unlink(tmpPath, () => {});
          return reject(new Error(
            `Arquivo salvo não é um .gz válido ` +
            `(magic bytes: 0x${magicBuf[0].toString(16).padStart(2,'0')} ` +
            `0x${magicBuf[1].toString(16).padStart(2,'0')}). ` +
            `Possível página de erro HTML do servidor.`
          ));
        }

        // Substitui atomicamente o arquivo anterior pelo novo
        fs.rename(tmpPath, destPath, (err) => {
          if (err) return reject(new Error(`Erro ao mover arquivo: ${err.message}`));
          console.log(`${getTimestamp()} 💾 Arquivo salvo em disco: ${destPath}`);
          console.log(`${getTimestamp()} ✅ Download completo: ${(bytesReceived / 1024 / 1024).toFixed(2)} MB`);
          resolve(destPath);
        });
      });

      fileStream.on('error', (err) => {
        fs.unlink(tmpPath, () => {});
        reject(new Error(`Erro ao gravar arquivo: ${err.message}`));
      });
    });

    req.on('error', (err) => {
      fileStream.destroy();
      fs.unlink(tmpPath, () => {});
      reject(new Error(`Erro de conexão TCP: ${err.message}`));
    });

    req.on('timeout', () => {
      req.destroy();
      fileStream.destroy();
      fs.unlink(tmpPath, () => {});
      reject(new Error('Timeout de 90s excedido'));
    });

    req.end();
  });
}

// ═══════════════════════════════════════════════════════════════════
// FUNÇÃO PRINCIPAL: Baixa para disco, descompacta e parseia
// ═══════════════════════════════════════════════════════════════════
async function fetchFromINPE(attempt = 1) {
  try {
    console.log(`${getTimestamp()} 📡 [Tentativa ${attempt}/${MAX_RETRIES}] Baixando .gz do INPE...`);

    // 1. Download → data/last_forecast.gz
    await downloadGzToFile(INPE_URL, GZ_FILE_PATH);

    // 2. Lê o arquivo do disco
    const compressedBuffer = fs.readFileSync(GZ_FILE_PATH);
    const compressedSize = compressedBuffer.length;
    console.log(`${getTimestamp()} 📂 Lido do disco: ${(compressedSize / 1024 / 1024).toFixed(2)} MB`);

    // 3. Descompacta via zlib
    console.log(`${getTimestamp()} 🔓 Descompactando arquivo .gz...`);
    const decompressedBuffer = await gunzip(compressedBuffer);
    const decompressedSize = decompressedBuffer.length;
    console.log(`${getTimestamp()} 📦 Descompactado: ${(decompressedSize / 1024).toFixed(1)} KB (razão: ${(decompressedSize / compressedSize).toFixed(1)}x)`);

    // 4. Parse do JSON
    const parsedData = JSON.parse(decompressedBuffer.toString('utf-8'));
    console.log(`${getTimestamp()} ✅ Dados processados com sucesso!`);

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
// FUNÇÃO AUXILIAR: Tenta reaproveitar o .gz em disco (entre restarts)
// ═══════════════════════════════════════════════════════════════════

/**
 * Se data/last_forecast.gz existir e for mais recente que CACHE_DURATION,
 * lê e parseia sem baixar novamente — útil após reinicialização do servidor.
 */
async function tryLoadFromDisk() {
  if (!fs.existsSync(GZ_FILE_PATH)) return null;

  const stat = fs.statSync(GZ_FILE_PATH);
  const fileAgeMs = Date.now() - stat.mtimeMs;

  if (fileAgeMs > CACHE_DURATION) {
    console.log(`${getTimestamp()} 🗑️  Arquivo em disco expirado (${Math.floor(fileAgeMs / 1000)}s atrás) — será substituído`);
    return null;
  }

  try {
    console.log(`${getTimestamp()} 💾 Reutilizando .gz do disco (${Math.floor(fileAgeMs / 1000)}s atrás): ${GZ_FILE_PATH}`);
    const compressedBuffer = fs.readFileSync(GZ_FILE_PATH);
    const decompressedBuffer = await gunzip(compressedBuffer);
    const parsedData = JSON.parse(decompressedBuffer.toString('utf-8'));
    console.log(`${getTimestamp()} ✅ Dados carregados do disco com sucesso!`);
    return { data: parsedData, timestamp: stat.mtimeMs };
  } catch (err) {
    console.warn(`${getTimestamp()} ⚠️ Falha ao ler .gz do disco: ${err.message} — baixando novamente`);
    return null;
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

  // Info do arquivo em disco
  let diskFile = null;
  if (fs.existsSync(GZ_FILE_PATH)) {
    const stat = fs.statSync(GZ_FILE_PATH);
    diskFile = {
      path: GZ_FILE_PATH,
      sizeKB: (stat.size / 1024).toFixed(1),
      ageSeconds: Math.floor((Date.now() - stat.mtimeMs) / 1000),
      lastModified: stat.mtime.toISOString(),
    };
  }

  res.json({
    status: 'ok',
    service: 'lightning-cast-proxy',
    source: 'INPE .gz (descompactado)',
    hasCache: hasCache,
    cacheAge: cacheAge,
    diskFile: diskFile,
    timestamp: new Date().toISOString(),
  });
});

// ═══════════════════════════════════════════════════════════════════
// ENDPOINT RAIZ: /
// ═══════════════════════════════════════════════════════════════════
app.get('/', (req, res) => {
  res.json({
    service: 'Lightning Cast Proxy',
    version: '2.0.0',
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
    console.log(`${getTimestamp()} 📁 Diretório de dados: ${DATA_DIR}`);

    // Tenta reaproveitar .gz existente no disco antes de baixar
    const diskResult = await tryLoadFromDisk();

    if (diskResult) {
      cachedData = diskResult.data;
      cacheTimestamp = diskResult.timestamp;
      console.log(`${getTimestamp()} ✅ Cache inicial carregado do disco!`);
    } else {
      console.log(`${getTimestamp()} 📥 Carregando cache inicial (download → disco → descompressão)...`);
      cachedData = await fetchFromINPE();
      cacheTimestamp = Date.now();
      console.log(`${getTimestamp()} ✅ Cache inicial carregado e salvo em disco!`);
    }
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