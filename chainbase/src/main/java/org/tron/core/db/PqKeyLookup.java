package org.tron.core.db;

import java.util.function.Function;
import org.tron.core.store.PqPublicKeyStore;
import org.tron.protos.Protocol.PqPublicKeyRecord;

/** A read-only view shared by nested TVM calls for one execution. */
public final class PqKeyLookup implements AutoCloseable {

  private Function<byte[], PqPublicKeyRecord> reader;
  private RuntimeException failure;

  public PqKeyLookup(Function<byte[], PqPublicKeyRecord> reader) {
    this.reader = reader;
  }

  public static PqKeyLookup forParent(PqSignatureContext parent, PqPublicKeyStore registry) {
    return new PqKeyLookup(address -> {
      if (!parent.isActive()) {
        return null;
      }
      // Restrict the snapshot override to this lookup. TVM permissions use execution state.
      try (PqSignatureContext.ReadScope ignored = parent.open()) {
        return registry.find(address);
      }
    });
  }

  public PqPublicKeyRecord find(byte[] address) {
    try {
      return reader.apply(address);
    } catch (RuntimeException e) {
      failure = e;
      throw e;
    }
  }

  @Override
  public void close() {
    // A retained transaction trace must not keep the parent snapshots alive.
    reader = null;
    // TVM may have converted a local database failure into a contract return value.
    if (failure != null) {
      throw failure;
    }
  }
}
