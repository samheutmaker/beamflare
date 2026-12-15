import type { IncomingRequestCfBotManagement, IncomingRequestCfProperties } from "../types"

export interface RequestCfMeta {
  readonly httpVersion?: string
  readonly httpProtocol?: string
  readonly tlsVersion?: string
  readonly tlsCipher?: string
}

const DEFAULT_BOT_MANAGEMENT: IncomingRequestCfBotManagement = Object.freeze({
  score: 99,
  verifiedBot: false,
  corporateProxy: false,
  staticResource: false
})

const EMPTY_HOST_METADATA: Readonly<Record<string, unknown>> = Object.freeze({})

interface EnvCfBase {
  readonly colo: string
  readonly country: string
  readonly city: string
  readonly region: string
  readonly regionCode: string
  readonly continent: string
  readonly timezone: string
  readonly asn: number
  readonly asOrganization: string
  readonly tlsVersion: string
  readonly tlsCipher: string
  readonly latitude: string
  readonly longitude: string
  readonly postalCode: string
}

let cachedEnvBase: EnvCfBase | null = null
const cfByProtocol = new Map<string, IncomingRequestCfProperties>()
let cachedHttp11Cf: IncomingRequestCfProperties | null = null

const getEnvBase = (): EnvCfBase => {
  if (cachedEnvBase !== null) return cachedEnvBase
  const rawAsn = process.env.BEAMFLARE_ASN
  const parsedAsn = rawAsn !== undefined ? Number(rawAsn) : 13335
  cachedEnvBase = {
    colo: process.env.BEAMFLARE_COLO || "SJC",
    country: process.env.BEAMFLARE_COUNTRY || "US",
    city: process.env.BEAMFLARE_CITY || "San Jose",
    region: process.env.BEAMFLARE_REGION || "California",
    regionCode: process.env.BEAMFLARE_REGION_CODE || "CA",
    continent: process.env.BEAMFLARE_CONTINENT || "NA",
    timezone: process.env.BEAMFLARE_TIMEZONE || "America/Los_Angeles",
    asn: Number.isFinite(parsedAsn) && parsedAsn > 0 ? parsedAsn : 13335,
    asOrganization: process.env.BEAMFLARE_AS_ORG || "Beamflare",
    tlsVersion: process.env.BEAMFLARE_TLS_VERSION || "TLSv1.3",
    tlsCipher: process.env.BEAMFLARE_TLS_CIPHER || "AEAD-AES256-GCM-SHA384",
    latitude: process.env.BEAMFLARE_LATITUDE || "37.3382",
    longitude: process.env.BEAMFLARE_LONGITUDE || "-121.8863",
    postalCode: process.env.BEAMFLARE_POSTAL_CODE || "95113"
  }
  return cachedEnvBase
}

const buildFrozenCf = (httpProtocol: string, tlsVersion?: string, tlsCipher?: string): IncomingRequestCfProperties => {
  const base = getEnvBase()
  return Object.freeze({
    colo: base.colo,
    country: base.country,
    city: base.city,
    region: base.region,
    regionCode: base.regionCode,
    continent: base.continent,
    timezone: base.timezone,
    asn: base.asn,
    asOrganization: base.asOrganization,
    httpProtocol,
    tlsVersion: tlsVersion || base.tlsVersion,
    tlsCipher: tlsCipher || base.tlsCipher,
    clientTcpRtt: 1,
    edgeRequestKeepAliveStatus: 1,
    latitude: base.latitude,
    longitude: base.longitude,
    postalCode: base.postalCode,
    hostMetadata: EMPTY_HOST_METADATA,
    botManagement: DEFAULT_BOT_MANAGEMENT
  })
}

export const getRequestCfProperties = (meta?: RequestCfMeta): IncomingRequestCfProperties => {
  if (!meta || (!meta.httpProtocol && (!meta.httpVersion || meta.httpVersion === "1.1") && !meta.tlsVersion && !meta.tlsCipher)) {
    if (cachedHttp11Cf === null) {
      cachedHttp11Cf = buildFrozenCf("HTTP/1.1")
      cfByProtocol.set("HTTP/1.1", cachedHttp11Cf)
    }
    return cachedHttp11Cf
  }

  const httpProtocol =
    meta.httpProtocol ||
    (meta.httpVersion ? (meta.httpVersion.startsWith("HTTP/") ? meta.httpVersion : `HTTP/${meta.httpVersion}`) : "HTTP/1.1")

  if (!meta.tlsVersion && !meta.tlsCipher) {
    let cached = cfByProtocol.get(httpProtocol)
    if (cached === undefined) {
      cached = buildFrozenCf(httpProtocol)
      cfByProtocol.set(httpProtocol, cached)
    }
    return cached
  }

  return buildFrozenCf(httpProtocol, meta.tlsVersion, meta.tlsCipher)
}

export const attachRequestCf = <T extends Request>(req: T, meta?: RequestCfMeta): T => {
  const cfProps = getRequestCfProperties(meta)
  Object.defineProperty(req, "cf", {
    value: cfProps,
    enumerable: true,
    configurable: true,
    writable: true
  })
  return req
}
