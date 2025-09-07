#!/usr/bin/env python3
import argparse
import json
import os
import signal
import sys
import time
from typing import Iterable, Optional, Tuple, List

import grpc

# Stubs generated from proto/kuksa/val/v2/{val.proto,types.proto}
from kuksa.val.v2 import val_pb2, val_pb2_grpc, types_pb2

# -------------------- auth / channel --------------------
def _auth_metadata(token: Optional[str]) -> Iterable[Tuple[str, str]]:
    if token:
        return (("authorization", f"Bearer {token}"),)
    return ()

def _make_channel(addr: str, use_tls: bool, ca_cert: Optional[str]) -> grpc.Channel:
    if not use_tls:
        return grpc.insecure_channel(addr)
    if not ca_cert:
        sys.exit("TLS requested but --ca-cert not provided")
    with open(ca_cert, "rb") as f:
        creds = grpc.ssl_channel_credentials(root_certificates=f.read())
    return grpc.secure_channel(addr, creds)

# -------------------- helpers: value building --------------------
_FIELD_NAMES = ("bool", "int32", "uint32", "int64", "uint64", "float", "double", "string")

def _value_from_field_and_text(field: str, raw: str) -> types_pb2.Value:
    """Build a types_pb2.Value with EXACT oneof <field> set from raw text."""
    v = types_pb2.Value()
    if field == "bool":
        s = raw.strip().lower()
        if s in ("1", "true", "t", "yes", "y"):
            v.bool = True
        elif s in ("0", "false", "f", "no", "n"):
            v.bool = False
        else:
            raise ValueError(f"'{raw}' is not boolean-like")
    elif field == "int32":
        x = int(raw, 0)
        # protobuf will range-check; we just assign
        v.int32 = x
    elif field == "uint32":
        x = int(raw, 0)
        v.uint32 = x & 0xFFFFFFFF
    elif field == "int64":
        v.int64 = int(raw, 0)
    elif field == "uint64":
        x = int(raw, 0)
        v.uint64 = x & 0xFFFFFFFFFFFFFFFF
    elif field == "float":
        v.float = float(raw)
    elif field == "double":
        v.double = float(raw)
    elif field == "string":
        v.string = raw
    else:
        raise ValueError(f"Unsupported field: {field}")
    return v

def _extract_value(dp: types_pb2.Datapoint):
    """
    Robustly extract a typed value from Datapoint across kuksa.val.v2 builds.
    Do NOT use dp.WhichOneof(...). Just check the fields directly.
    """
    # Value present?
    if hasattr(dp, "value") and dp.HasField("value"):
        v = dp.value
        typed = v.WhichOneof("typed_value")  # this IS a real oneof on Value
        return getattr(v, typed) if typed else None

    # Failure present?
    if hasattr(dp, "failure") and dp.HasField("failure"):
        f = dp.failure
        detail = {}
        for name in ("reason", "message", "code", "description"):
            if hasattr(f, name):
                val = getattr(f, name)
                if isinstance(val, (str, bytes)) and not val:
                    continue
                detail[name] = val
        return {"failure": detail or "unknown failure"}

    # Nothing recognizable
    return None

def _guess_primary_field(raw: str) -> str:
    """Heuristic best-guess from text → protobuf field name."""
    s = raw.strip().lower()
    if s in ("1", "0", "true", "false", "t", "f", "yes", "no", "y", "n"):
        return "bool"
    # int?
    try:
        int(raw, 0)
        return "int64"  # safe default for integers
    except Exception:
        pass
    # float?
    try:
        float(raw)
        return "double"  # safe default for real numbers
    except Exception:
        pass
    return "string"

def _candidate_fields(raw: str, forced: Optional[str]) -> List[str]:
    """
    Order to try. If --type given, return only that field.
    Else start with heuristic field, then sensible fallbacks.
    """
    if forced:
        forced = forced.lower()
        if forced not in _FIELD_NAMES:
            raise SystemExit(f"--type must be one of: {', '.join(_FIELD_NAMES)}")
        return [forced]

    first = _guess_primary_field(raw)
    # Fallback order chosen to quickly cover common mismatches:
    order = {
        "bool":   ["bool", "string"],
        "int64":  ["int64", "uint64", "int32", "uint32", "double", "float", "string"],
        "double": ["double", "float", "int64", "uint64", "int32", "uint32", "string"],
        "string": ["string", "bool", "int64", "uint64", "double", "float", "int32", "uint32"],
    }[first]
    # Deduplicate while preserving order
    seen, result = set(), []
    for f in order:
        if f not in seen:
            result.append(f); seen.add(f)
    return result

# -------------------- core ops --------------------
def do_get(stub, path: str, token: Optional[str]):
    req = val_pb2.GetValueRequest(signal_id=types_pb2.SignalID(path=path))
    resp = stub.GetValue(req, metadata=_auth_metadata(token))
    out = {
        "path": path,
        "timestamp": resp.data_point.timestamp.ToJsonString()
        if hasattr(resp.data_point, "timestamp") and resp.data_point.HasField("timestamp")
        else None,
        "value": _extract_value(resp.data_point),
    }
    print(json.dumps(out, indent=2, ensure_ascii=False))

def _attempt_publish(stub, path: str, raw: str, field: str, token: Optional[str]):
    dp = types_pb2.Datapoint()
    dp.value.CopyFrom(_value_from_field_and_text(field, raw))
    req = val_pb2.PublishValueRequest(
        signal_id=types_pb2.SignalID(path=path),
        data_point=dp
    )
    stub.PublishValue(req, metadata=_auth_metadata(token))
    return field

def _attempt_actuate(stub, path: str, raw: str, field: str, token: Optional[str]):
    val_msg = _value_from_field_and_text(field, raw)
    req = val_pb2.ActuateRequest(
        signal_id=types_pb2.SignalID(path=path),
        value=val_msg
    )
    stub.Actuate(req, metadata=_auth_metadata(token))
    return field

def _try_fields_with_retry(try_fn, fields: List[str]) -> str:
    """
    Call try_fn(field) iterating through candidate fields.
    On INVALID_ARGUMENT/FAILED_PRECONDITION, retry next field.
    """
    last_error = None
    for f in fields:
        try:
            return try_fn(f)
        except grpc.RpcError as e:
            code = e.code()
            # Most brokers return INVALID_ARGUMENT on type mismatch.
            if code in (grpc.StatusCode.INVALID_ARGUMENT, grpc.StatusCode.FAILED_PRECONDITION):
                last_error = e
                continue
            # Other errors → stop immediately
            raise
        except Exception as e:
            last_error = e
            continue
    # If we exhausted all fields
    if last_error:
        raise last_error
    raise RuntimeError("Unknown error while trying candidates")

def do_publish(stub, path: str, value: str, token: Optional[str], forced_type: Optional[str]):
    fields = _candidate_fields(value, forced_type)
    used = _try_fields_with_retry(
        lambda f: _attempt_publish(stub, path, value, f, token),
        fields
    )
    print(f"[publish] OK {path}={value} (as {used})")

def do_actuate(stub, path: str, value: str, token: Optional[str], forced_type: Optional[str]):
    fields = _candidate_fields(value, forced_type)
    used = _try_fields_with_retry(
        lambda f: _attempt_actuate(stub, path, value, f, token),
        fields
    )
    print(f"[actuate] OK {path}={value} (as {used})")

def do_subscribe(stub, paths, token: Optional[str], once: bool, timeout: Optional[float]):
    req = val_pb2.SubscribeRequest(signal_paths=list(paths))
    stream = stub.Subscribe(req, metadata=_auth_metadata(token))
    start = time.time()
    try:
        for msg in stream:
            for path, dp in msg.entries.items():
                print(json.dumps({
                    "path": path,
                    "timestamp": dp.timestamp.ToJsonString()
                    if hasattr(dp, "timestamp") and dp.HasField("timestamp") else None,
                    "value": _extract_value(dp),
                }, ensure_ascii=False))
            if once:
                break
            if timeout and (time.time() - start) >= timeout:
                break
    except KeyboardInterrupt:
        pass
    finally:
        stream.cancel()


# -------------------- CLI --------------------
def main():
    parser = argparse.ArgumentParser(
        description="KUKSA Databroker VSS CLI over gRPC (no kuksa-client, no metadata)."
    )
    parser.add_argument("--server", default="127.0.0.1:55555", help="host:port of Databroker")
    parser.add_argument("--token", help="JWT token (literal or file path)")
    parser.add_argument("--tls", action="store_true", help="Enable TLS (default: OFF)")
    parser.add_argument("--ca-cert", help="Path to CA cert (needed if --tls)")
    parser.add_argument("--type", dest="force_type",
                        help="Force value type (bool|int32|uint32|int64|uint64|float|double|string)")

    sub = parser.add_subparsers(dest="cmd", required=True)
    g = sub.add_parser("get"); g.add_argument("path")

    p = sub.add_parser("publish")
    p.add_argument("path"); p.add_argument("value")

    a = sub.add_parser("actuate")
    a.add_argument("path"); a.add_argument("value")

    s = sub.add_parser("subscribe")
    s.add_argument("paths", nargs="+")
    s.add_argument("--once", action="store_true")
    s.add_argument("--timeout", type=float)

    args = parser.parse_args()

    # token handling (literal or file path)
    token = None
    if args.token:
        if args.token.startswith("ey"):
            token = args.token
        else:
            if not os.path.exists(args.token):
                sys.exit(f"Token file not found: {args.token}")
            token = open(args.token, "r", encoding="utf-8").read().strip()

    channel = _make_channel(args.server, args.tls, args.ca_cert)
    stub = val_pb2_grpc.VALStub(channel)

    if args.cmd == "get":
        do_get(stub, args.path, token)
    elif args.cmd == "publish":
        do_publish(stub, args.path, args.value, token, args.force_type)
    elif args.cmd == "actuate":
        do_actuate(stub, args.path, args.value, token, args.force_type)
    elif args.cmd == "subscribe":
        signal.signal(signal.SIGINT, lambda s, f: (_ for _ in ()).throw(KeyboardInterrupt()))
        do_subscribe(stub, args.paths, token, args.once, args.timeout)


if __name__ == "__main__":
    main()
