from . import shared_playlist as SP
from . import common as C

def main():
    replicas = [
        SP.read_replica(C.DEFAULT_DATA_DIR, i)
        for i in range(1, 6)
    ]

    print("\n=== MILESTONE 5 REPLICA VERIFICATION ===")

    for i, data in enumerate(replicas, 1):
        print(
            f"N{i}: version={data['version']}, "
            f"tracks={len(data['tracks'])}, "
            f"token={data['last_token']}"
        )

    consistent = all(r == replicas[0] for r in replicas)
    complete = all(
        r["version"] == 10 and len(r["tracks"]) == 10
        for r in replicas
    )

    print("\nReplica consistency:", "PASS" if consistent else "FAIL")
    print("Transaction completeness:", "PASS" if complete else "FAIL")

    success = consistent and complete
    print("RESULT:", "PASS" if success else "FAIL")
    raise SystemExit(0 if success else 1)

if __name__ == "__main__":
    main()
