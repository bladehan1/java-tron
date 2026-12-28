package org.tron.common.runtime.vm;

import com.google.protobuf.ByteString;
import java.util.Arrays;
import javax.annotation.Resource;
import org.bouncycastle.util.encoders.Hex;
import org.junit.Assert;
import org.junit.BeforeClass;
import org.junit.Test;
import org.tron.api.GrpcAPI;
import org.tron.common.BaseTest;
import org.tron.common.TestConstants;
import org.tron.common.crypto.ECKey;
import org.tron.common.crypto.pqc.FNDSA512;
import org.tron.common.crypto.pqc.MLDSA44;
import org.tron.common.crypto.pqc.PQSchemeRegistry;
import org.tron.common.runtime.RuntimeImpl;
import org.tron.common.utils.ByteUtil;
import org.tron.common.utils.client.utils.AbiUtil;
import org.tron.core.Wallet;
import org.tron.core.capsule.AccountCapsule;
import org.tron.core.capsule.BlockCapsule;
import org.tron.core.capsule.CodeCapsule;
import org.tron.core.capsule.ContractCapsule;
import org.tron.core.capsule.PqPublicKeyCapsule;
import org.tron.core.capsule.TransactionCapsule;
import org.tron.core.config.args.Args;
import org.tron.core.db.PqKeyLookup;
import org.tron.core.db.PqSignatureContext;
import org.tron.core.db.TransactionTrace;
import org.tron.core.db2.ISession;
import org.tron.core.store.DynamicPropertiesStore;
import org.tron.core.store.PqPublicKeyStore;
import org.tron.core.store.StoreFactory;
import org.tron.core.vm.PQPrecompiledContracts;
import org.tron.core.vm.PrecompiledContracts.PrecompiledContract;
import org.tron.core.vm.repository.Repository;
import org.tron.core.vm.repository.RepositoryImpl;
import org.tron.protos.Protocol.AccountType;
import org.tron.protos.Protocol.PQScheme;
import org.tron.protos.Protocol.PqPublicKeyRecord;
import org.tron.protos.Protocol.Transaction.Contract.ContractType;
import org.tron.protos.contract.SmartContractOuterClass.SmartContract;
import org.tron.protos.contract.SmartContractOuterClass.TriggerSmartContract;

public class PqRegisteredKeyTest extends BaseTest {

  private static final byte[] HASH = new byte[32];

  @Resource
  private Wallet wallet;

  @BeforeClass
  public static void init() {
    Args.setParam(new String[]{"--output-directory", dbPath()}, TestConstants.TEST_CONF);
  }

  @Test
  public void falconParentVisibility() {
    FNDSA512 key = new FNDSA512();
    byte[] sig = key.sign(HASH);
    verifyViews(PQScheme.FN_DSA_512, key.getPublicKey(),
        Arrays.copyOfRange(sig, 1, FNDSA512.SIGNATURE_MAX_LENGTH),
        new PQPrecompiledContracts.VerifyFnDsa512(),
        new PQPrecompiledContracts.BatchValidateFnDsa512());
  }

  @Test
  public void mlDsaParentVisibility() {
    MLDSA44 key = new MLDSA44();
    verifyViews(PQScheme.ML_DSA_44, key.getPublicKey(), key.sign(HASH),
        new PQPrecompiledContracts.VerifyMlDsa44(),
        new PQPrecompiledContracts.BatchValidateMlDsa44());
  }

  private PqKeyLookup parent(int skip) {
    return PqKeyLookup.forParent(new PqSignatureContext(dbManager.getChainBaseManager(), skip),
        dbManager.getChainBaseManager().getPqPublicKeyStore());
  }

  private void verifyViews(PQScheme scheme, byte[] key, byte[] sig,
      PrecompiledContract single, PrecompiledContract batch) {
    byte[] address = PQSchemeRegistry.computeAddress(scheme, key);
    byte[] full = ByteUtil.merge(HASH, sig, key);
    byte[] ref = ByteUtil.merge(HASH, sig, address);
    byte[] mixed = encode(sig, key, address, "0x");
    byte[] both = encode(sig, key, address, hex(key));
    Assert.assertEquals(single.getEnergyForData(full), single.getEnergyForData(ref));
    Assert.assertEquals(batch.getEnergyForData(both), batch.getEnergyForData(mixed));
    Assert.assertTrue(mixed.length < both.length);
    DynamicPropertiesStore properties = dbManager.getDynamicPropertiesStore();
    PqPublicKeyStore store = dbManager.getChainBaseManager().getPqPublicKeyStore();
    try (ISession outer = dbManager.getRevokingStore().buildSession(true)) {
      properties.saveLatestVersion(42);
      properties.saveAllowPqPublicKeyRegistration(1L);
      try (ISession block = dbManager.getRevokingStore().buildSession(true);
          PqKeyLookup previous = parent(1)) {
        check(previous, single, batch, full, ref, mixed, false);
        store.put(address, new PqPublicKeyCapsule(PqPublicKeyRecord.newBuilder()
            .setScheme(scheme).setPublicKey(ByteString.copyFrom(key)).build()));
        check(previous, single, batch, full, ref, mixed, false);
        Assert.assertNotNull(store.find(address));
        try (PqKeyLookup child = parent(0)) {
          check(child, single, batch, full, ref, mixed, true);
        }
        properties.saveAllowPqPublicKeyRegistration(0L);
        try (PqKeyLookup disabled = parent(0)) {
          check(disabled, single, batch, full, ref, mixed, false);
        }
      }
      try (PqKeyLookup alternate = parent(0)) {
        check(alternate, single, batch, full, ref, mixed, false);
      }
    }
  }

  private void check(PqKeyLookup lookup, PrecompiledContract single, PrecompiledContract batch,
      byte[] full, byte[] ref, byte[] mixed, boolean visible) {
    Repository child = RepositoryImpl.createRoot(StoreFactory.getInstance(), lookup)
        .newRepositoryChild().newRepositoryChild();
    single.setRepository(child);
    batch.setRepository(child);
    Assert.assertArrayEquals(DataWord.ONE().getData(), single.execute(full).getRight());
    Assert.assertArrayEquals((visible ? DataWord.ONE() : DataWord.ZERO()).getData(),
        single.execute(ref).getRight());
    for (boolean constant : new boolean[]{true, false}) {
      batch.setConstantCall(constant);
      batch.setVmShouldEndInUs(System.nanoTime() / 1000 + 10_000_000L);
      byte[] bitmap = batch.execute(mixed).getRight();
      Assert.assertEquals(32, bitmap.length);
      Assert.assertEquals(1, bitmap[0]);
      Assert.assertEquals(visible ? 1 : 0, bitmap[1]);
    }
  }

  @Test
  public void staticCallUsesCommittedRegistryForTraceAndWallet() throws Exception {
    MLDSA44 key = new MLDSA44();
    byte[] owner = new ECKey().getAddress();
    byte[] target = new ECKey().getAddress();
    TriggerSmartContract call = TriggerSmartContract.newBuilder()
        .setOwnerAddress(ByteString.copyFrom(owner))
        .setContractAddress(ByteString.copyFrom(target))
        .setData(ByteString.copyFrom(ByteUtil.merge(HASH, key.sign(HASH), key.getAddress())))
        .build();
    try (ISession outer = dbManager.getRevokingStore().buildSession(true)) {
      DynamicPropertiesStore properties = dbManager.getDynamicPropertiesStore();
      properties.saveAllowCreationOfContracts(1L);
      properties.saveAllowMlDsa44(1L);
      properties.saveAllowTvmConstantinople(1L);
      properties.saveLatestVersion(42);
      properties.saveAllowPqPublicKeyRegistration(1L);
      AccountCapsule caller = new AccountCapsule(ByteString.copyFrom(owner), AccountType.Normal);
      caller.setBalance(1_000_000_000L);
      dbManager.getAccountStore().put(owner, caller);
      dbManager.getAccountStore().put(target,
          new AccountCapsule(ByteString.copyFrom(target), AccountType.Contract));
      dbManager.getContractStore().put(target, new ContractCapsule(SmartContract.newBuilder()
          .setOriginAddress(call.getOwnerAddress()).setContractAddress(call.getContractAddress())
          .setConsumeUserResourcePercent(100).build()));
      // Forward calldata to ML-DSA-44 via STATICCALL and return its 32-byte result.
      dbManager.getCodeStore().put(target, new CodeCapsule(
          Hex.decode("3660006000376020600036600063020000185afa5060206000f3")));
      try (ISession block = dbManager.getRevokingStore().buildSession(true)) {
        PqSignatureContext parent = new PqSignatureContext(dbManager.getChainBaseManager(), 1);
        dbManager.getChainBaseManager().getPqPublicKeyStore().put(key.getAddress(),
            new PqPublicKeyCapsule(PqPublicKeyRecord.newBuilder().setScheme(PQScheme.ML_DSA_44)
                .setPublicKey(ByteString.copyFrom(key.getPublicKey())).build()));
        Assert.assertArrayEquals(DataWord.ZERO().getData(), executeTrace(call, parent));
        Assert.assertArrayEquals(DataWord.ONE().getData(), executeTrace(call,
            new PqSignatureContext(dbManager.getChainBaseManager(), 0)));
        // The genesis witness contains a long message, not a TVM address.
        BlockCapsule head = new BlockCapsule(1, dbManager.getChainBaseManager().getHeadBlockId(),
            1623529947843L, call.getOwnerAddress());
        dbManager.getBlockStore().put(head.getBlockId().getBytes(), head);
        properties.saveLatestBlockHeaderHash(head.getBlockId().getByteString());
        properties.saveLatestBlockHeaderNumber(head.getNum());
        GrpcAPI.TransactionExtention.Builder result = GrpcAPI.TransactionExtention.newBuilder();
        wallet.triggerConstantContract(call,
            wallet.createTransactionCapsule(call, ContractType.TriggerSmartContract),
            result, GrpcAPI.Return.newBuilder());
        Assert.assertArrayEquals(DataWord.ONE().getData(),
            result.getConstantResult(0).toByteArray());
      }
    }
  }

  private byte[] executeTrace(TriggerSmartContract call, PqSignatureContext parent)
      throws Exception {
    TransactionCapsule trx = wallet.createTransactionCapsule(call,
        ContractType.TriggerSmartContract);
    trx.setFeeLimit(100_000_000L);
    TransactionTrace trace = new TransactionTrace(trx,
        StoreFactory.getInstance(), new RuntimeImpl());
    trace.init(null);
    trace.exec(parent);
    Assert.assertNull(trace.getTransactionContext().getProgramResult().getException());
    return trace.getTransactionContext().getProgramResult().getHReturn();
  }

  @Test
  public void localReadFailureEscapesVm() {
    MLDSA44 key = new MLDSA44();
    PrecompiledContract single = new PQPrecompiledContracts.VerifyMlDsa44();
    IllegalStateException failure = new IllegalStateException("registry unavailable");
    PqKeyLookup lookup = new PqKeyLookup(address -> {
      throw failure;
    });
    single.setRepository(RepositoryImpl.createRoot(StoreFactory.getInstance(), lookup));
    single.execute(ByteUtil.merge(HASH, key.sign(HASH), key.getAddress()));
    Assert.assertSame(failure, Assert.assertThrows(IllegalStateException.class, lookup::close));
  }

  private static byte[] encode(byte[] sig, byte[] key, byte[] address, String second) {
    byte[] padded = new byte[32];
    System.arraycopy(address, 0, padded, 32 - address.length, address.length);
    return Hex.decode(AbiUtil.parseParameters("batch(bytes32,bytes[],bytes[],bytes32[])",
        Arrays.asList(hex(HASH), Arrays.asList(hex(sig), hex(sig)),
            Arrays.asList(hex(key), second), Arrays.asList(hex(padded), hex(padded)))));
  }

  private static String hex(byte[] data) {
    return "0x" + Hex.toHexString(data);
  }
}
