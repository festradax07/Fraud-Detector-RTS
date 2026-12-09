// Package settlement implementa el servicio Settlement: segundo servicio
// del hot path. Recibe la decisión del Fraud-Engine, registra el resultado
// (commit / rechazo / aborto por timeout) y devuelve la latencia de extremo
// a extremo. cmd/settlement solo lo conecta a la red.
//
// Vive en internal/ y no en cmd/settlement porque un paquete main no se
// puede importar: los tests del Fraud-Engine levantan este mismo servidor,
// real, en un puerto TCP real.
//
// El registro va a Redis, con TTL; el registro durable es la auditoría, a
// partir de los eventos que publica en Kafka (ADR-0019, ADR-0025).
package settlement

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"strconv"
	"time"

	"github.com/redis/go-redis/v9"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/metadata"

	"fd_rts/internal/eventos"
	"fd_rts/internal/fallas"
	"fd_rts/internal/presupuesto"
	"fd_rts/internal/registro"
	pb "fd_rts/proto"
)

// TrailerSettleUs es la clave del trailer gRPC donde Settlement informa su
// tiempo interno de procesamiento (C_settle), en microsegundos. Con eso el
// Fraud-Engine separa el costo de la llamada en C_settle y C_net:
//
//	C_net = tiempo total de la llamada - C_settle
//
// Va en metadata (no en el .proto) para no cambiar el contrato. Es un
// TRAILER y no un header: el header viaja antes del cuerpo y el trailer
// después, y este dato se conoce recién al terminar. Además el trailer
// viaja también cuando la respuesta es un error.
//
// Las claves de metadata van en minúscula: HTTP/2 las normaliza así.
const TrailerSettleUs = "x-settle-us"

// NuevoServidor arma el servicio sobre un cliente de Redis. prefijo separa
// las claves ("drts:" en el servicio, uno único por test). eventos publica
// cada registro en Kafka sin bloquear; nil = deshabilitado. ttl es cuánto
// vive cada registro en Redis (0 = sin vencimiento).
//
// Por qué TTL: el registro durable es la auditoría (los eventos en Kafka,
// ADR-0025). El de Redis solo tiene que durar mientras un cliente pueda
// reintentar el mismo tx_id: es lo que necesita la idempotencia (ADR-0013).
// Sin TTL crecía sin límite (~1M de claves por hora a 300 RPS).
func NuevoServidor(rdb *redis.Client, prefijo string, eventos *eventos.Productor, ttl time.Duration) *Servidor {
	return &Servidor{rdb: rdb, prefijo: prefijo, eventos: eventos, ttl: ttl}
}

// Servidor implementa el servicio Settlement del .proto.
type Servidor struct {
	pb.UnimplementedSettlementServer
	rdb *redis.Client
	// prefijo de claves: "drts:" en el servicio, uno único por test.
	prefijo string
	eventos *eventos.Productor
	ttl     time.Duration
}

// ClaveRegistro es la clave de Redis donde queda el registro de txID.
func (s *Servidor) ClaveRegistro(txID string) string {
	return Clave(s.prefijo, txID)
}

// Clave es la clave de Redis del registro de txID. El formato vive acá,
// en el dueño del registro: el Fraud-Engine también la lee (en el viaje 1 a
// Redis) para responder un reintento con lo que ya quedó registrado
// (ADR-0027).
func Clave(prefijo, txID string) string {
	return prefijo + "settle:" + txID
}

// Registro es lo que quedó registrado de una transacción con resultado
// FINAL.
type Registro struct {
	Estado    pb.TxStatus // STATUS_COMMITTED o STATUS_REJECTED_FRAUD
	Motivo    string      // rejection_reason, si fue rechazada
	Score     float64
	Degradada bool
}

// LeerRegistro interpreta el hash que escribe CommitTransaction. ok es false
// si no hay un resultado FINAL: la clave no existe (map vacío) o el estado
// es STATUS_ABORTED_TIMEOUT, que un reintento a tiempo puede reemplazar (es
// la misma regla que registrarUnaVez). Función pura.
func LeerRegistro(campos map[string]string) (r Registro, ok bool) {
	r.Estado = pb.TxStatus(pb.TxStatus_value[campos["estado"]])
	if r.Estado != pb.TxStatus_STATUS_COMMITTED && r.Estado != pb.TxStatus_STATUS_REJECTED_FRAUD {
		return Registro{}, false
	}
	r.Motivo = campos["rejection_reason"]
	// go-redis guarda los bool como "1"/"0" y los float con strconv: un
	// campo ilegible queda en su valor cero (el estado es lo que decide).
	r.Score, _ = strconv.ParseFloat(campos["risk_score"], 64)
	r.Degradada = campos["is_degraded"] == "1"
	return r, true
}

// CommitTransaction registra el resultado de la transacción y devuelve la
// latencia de extremo a extremo. Informa su tiempo interno en el trailer
// TrailerSettleUs.
func (s *Servidor) CommitTransaction(ctx context.Context, req *pb.SettlementRequest) (*pb.SettlementResponse, error) {
	inicio := time.Now()

	// C_settle: al salir (por cualquier return, también los de error), se
	// informa el tiempo interno en el trailer. El defer corre antes de que
	// gRPC mande la respuesta, así que el trailer llega a tiempo.
	defer func() {
		// Si el cliente ya se fue (venció su timeout o canceló), no hay a
		// quién mandarle el trailer: gRPC devolvería "SendHeader called
		// multiple times". Ojo: que el cliente se haya ido NO deshace lo que
		// ya se hizo acá (ambigüedad del timeout, ADR-0013).
		if ctx.Err() != nil {
			return
		}
		us := strconv.FormatInt(time.Since(inicio).Microseconds(), 10)
		if err := grpc.SetTrailer(ctx, metadata.Pairs(TrailerSettleUs, us)); err != nil {
			slog.Warn("no se pudo poner el trailer", "tx_id", req.TxId, "error", err)
		}
	}()

	// Errores con motivo (ErrorInfo), igual que el motor (ADR-0005).
	if req.TxId == "" {
		return nil, fallas.Nueva(codes.InvalidArgument, fallas.RequestInvalida, "falta tx_id")
	}
	if req.Evaluation == nil {
		return nil, fallas.Nueva(codes.InvalidArgument, fallas.RequestInvalida, "falta evaluation")
	}

	estado := pb.TxStatus_STATUS_COMMITTED
	if req.Evaluation.IsFraud {
		estado = pb.TxStatus_STATUS_REJECTED_FRAUD
	}

	// Latencia de extremo a extremo: desde que el cliente emitió la
	// transacción hasta ahora. Compara relojes de dos procesos: vale en una
	// sola máquina; entre hosts depende de que los relojes estén
	// sincronizados (ADR-0018).
	var latencia time.Duration
	if req.EmissionTimestampNs > 0 {
		latencia = inicio.Sub(time.Unix(0, req.EmissionTimestampNs))
		// Tiempo real (firm): una respuesta correcta que llega tarde es una
		// falla. Si ya se pasó el deadline global, NO se compromete nada.
		if latencia > presupuesto.DeadlineGlobal {
			estado = pb.TxStatus_STATUS_ABORTED_TIMEOUT
		}
	}

	// Registro en Redis, con el script registrarUnaVez: si el tx_id ya tiene
	// un resultado final, gana ese (idempotencia de verdad). El primer
	// argumento es el TTL en segundos; después, los campos.
	campos := []any{
		int64(s.ttl.Seconds()),
		"estado", estado.String(),
		"user_id", req.UserId,
		"amount", req.Amount,
		"is_fraud", req.Evaluation.IsFraud,
		"rejection_reason", req.Evaluation.RejectionReason,
		"risk_score", req.Evaluation.RiskScore,
		"is_degraded", req.Evaluation.IsDegraded,
		"latencia_us", latencia.Microseconds(),
		"registrado_ns", inicio.UnixNano(),
	}
	res, err := registrarUnaVez.Run(ctx, s.rdb, []string{s.ClaveRegistro(req.TxId)}, campos...).StringSlice()
	if err == nil && len(res) != 2 {
		err = fmt.Errorf("respuesta inesperada del script: %v", res)
	}
	if err != nil {
		slog.Warn("sin registrar", "tx_id", req.TxId, "error", err)
		// Sin registro no hay commit: fail-closed.
		if errors.Is(err, context.DeadlineExceeded) {
			return nil, fallas.Nueva(codes.DeadlineExceeded, fallas.RedisTimeout, "se agotó el deadline registrando la transacción")
		}
		return nil, fallas.Nueva(codes.Unavailable, fallas.RedisNoDisponible, "no se pudo registrar la transacción")
	}

	// Lo que quedó registrado (puede ser el resultado de un intento anterior).
	registrado := pb.TxStatus(pb.TxStatus_value[res[0]])
	motivo := res[1]
	if registrado != estado {
		// Normal en un reintento (mismo tx_id): gana el primer resultado final.
		slog.Info("reintento: se mantiene el resultado registrado", "tx_id", req.TxId, "registrado", registrado, "evaluado", estado)
	}
	if registro.Depurando(ctx) {
		slog.DebugContext(ctx, "registrada", "tx_id", req.TxId, "estado", registrado, "latencia_e2e", latencia)
	}
	// Lo que quedó registrado, al cold path (no bloquea). En un reintento se
	// vuelve a publicar el mismo resultado: los consumidores son idempotentes
	// por tx_id (ADR-0013).
	s.eventos.PublicarLiquidada(&pb.TransaccionLiquidada{
		TxId:            req.TxId,
		UserId:          req.UserId,
		Amount:          req.Amount,
		Estado:          registrado,
		RejectionReason: motivo,
		LatenciaE2EUs:   latencia.Microseconds(),
		RegistradoNs:    inicio.UnixNano(),
	})
	// Message: para un rechazo, el motivo registrado (el motor lo necesita si
	// un reintento se evaluó distinto); si no, el nombre del estado.
	mensaje := registrado.String()
	if registrado == pb.TxStatus_STATUS_REJECTED_FRAUD {
		mensaje = motivo
	}
	return &pb.SettlementResponse{
		TxId:              req.TxId,
		Status:            registrado,
		EndToEndLatencyMs: latencia.Milliseconds(),
		Message:           mensaje,
	}, nil
}

// registrarUnaVez escribe el registro de una transacción salvo que ya tenga
// un resultado FINAL (COMMITTED o REJECTED_FRAUD): en ese caso gana el
// primero. ABORTED_TIMEOUT no es final (no se comprometió nada), así que un
// reintento a tiempo puede reemplazarlo. Devuelve {estado, rejection_reason}
// de lo que quedó registrado.
//
// Por qué un script y no HGET + HSET desde Go: "fijarse y después escribir"
// en dos comandos deja una ventana donde dos reintentos simultáneos se
// cuelan entre medio. Redis ejecuta un script Lua entero sin intercalar
// comandos de otros clientes: es atómico, y es un solo viaje de red.
//
// En Lua, HGET de un campo inexistente devuelve false (no nil).
// ARGV[1] es el TTL en segundos (0 = sin vencimiento); unpack(ARGV, 2) son
// los pares campo/valor.
var registrarUnaVez = redis.NewScript(fmt.Sprintf(`
local actual = redis.call('HGET', KEYS[1], 'estado')
if actual ~= %q and actual ~= %q then
  redis.call('HSET', KEYS[1], unpack(ARGV, 2))
  local ttl = tonumber(ARGV[1])
  if ttl > 0 then redis.call('EXPIRE', KEYS[1], ttl) end
end
return {redis.call('HGET', KEYS[1], 'estado'), redis.call('HGET', KEYS[1], 'rejection_reason') or ''}
`, pb.TxStatus_STATUS_COMMITTED.String(), pb.TxStatus_STATUS_REJECTED_FRAUD.String()))
