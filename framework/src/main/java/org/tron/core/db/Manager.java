package org.tron.core.db;

import static org.tron.common.math.Maths.floorDiv;
import static org.tron.common.math.Maths.max;
import static org.tron.common.math.Maths.min;
import static org.tron.common.utils.Commons.adjustBalance;
import static org.tron.core.Constant.TRANSACTION_MAX_BYTE_SIZE;
import static org.tron.protos.Protocol.Transaction.Contract.ContractType.TransferContract;
import static org.tron.protos.Protocol.Transaction.Result.contractResult.SUCCESS;

import com.google.common.cache.Cache;
import com.google.common.cache.CacheBuilder;
import com.google.common.collect.Lists;
import com.google.common.primitives.Longs;
import com.google.protobuf.ByteString;
import io.prometheus.client.Histogram;
import java.nio.file.Files;
import java.nio.file.LinkOption;
import java.nio.file.Path;
import java.nio.file.Paths;
import java.time.ZoneOffset;
import java.time.format.DateTimeFormatter;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collection;
import java.util.Collections;
import java.util.Comparator;
import java.util.Date;
import java.util.HashMap;
import java.util.HashSet;
import java.util.LinkedList;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.NoSuchElementException;
import java.util.Objects;
import java.util.Optional;
import java.util.Set;
import java.util.concurrent.BlockingQueue;
import java.util.concurrent.Callable;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Future;
import java.util.concurrent.LinkedBlockingQueue;
import java.util.concurrent.PriorityBlockingQueue;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;
import java.util.stream.Collectors;
import javax.annotation.PostConstruct;
import lombok.Getter;
import lombok.Setter;
import lombok.extern.slf4j.Slf4j;
import org.apache.commons.collections4.CollectionUtils;
import org.bouncycastle.util.encoders.Hex;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.stereotype.Component;
import org.tron.api.GrpcAPI.TransactionInfoList;
import org.tron.common.args.GenesisBlock;
import org.tron.common.bloom.Bloom;
import org.tron.common.cron.CronExpression;
import org.tron.common.crypto.SignUtils;
import org.tron.common.es.ExecutorServiceManager;
import org.tron.common.exit.ExitManager;
import org.tron.common.logsfilter.EventPluginLoader;
import org.tron.common.logsfilter.FilterQuery;
import org.tron.common.logsfilter.capsule.BlockFilterCapsule;
import org.tron.common.logsfilter.capsule.BlockLogTriggerCapsule;
import org.tron.common.logsfilter.capsule.ContractTriggerCapsule;
import org.tron.common.logsfilter.capsule.LogsFilterCapsule;
import org.tron.common.logsfilter.capsule.SolidityTriggerCapsule;
import org.tron.common.logsfilter.capsule.TransactionLogTriggerCapsule;
import org.tron.common.logsfilter.capsule.TriggerCapsule;
import org.tron.common.logsfilter.queue.FilterCapsuleQueue;
import org.tron.common.logsfilter.trigger.ContractEventTrigger;
import org.tron.common.logsfilter.trigger.ContractLogTrigger;
import org.tron.common.logsfilter.trigger.ContractTrigger;
import org.tron.common.logsfilter.trigger.Trigger;
import org.tron.common.math.StrictMathWrapper;
import org.tron.common.overlay.message.Message;
import org.tron.common.parameter.CommonParameter;
import org.tron.common.prometheus.MetricKeys;
import org.tron.common.prometheus.MetricLabels;
import org.tron.common.prometheus.Metrics;
import org.tron.common.runtime.RuntimeImpl;
import org.tron.common.storage.metric.ArchiveDbSizeMetrics;
import org.tron.common.utils.ByteArray;
import org.tron.common.utils.JsonUtil;
import org.tron.common.utils.Pair;
import org.tron.common.utils.SessionOptional;
import org.tron.common.utils.Sha256Hash;
import org.tron.common.utils.StringUtil;
import org.tron.common.zksnark.MerkleContainer;
import org.tron.consensus.Consensus;
import org.tron.consensus.base.Param.Miner;
import org.tron.core.ChainBaseManager;
import org.tron.core.Constant;
import org.tron.core.Wallet;
import org.tron.core.actuator.ActuatorConstant;
import org.tron.core.actuator.ActuatorCreator;
import org.tron.core.archive.checkpoint.StateArchiveCheckpointStartup;
import org.tron.core.archive.query.StateArchiveQuerySessions;
import org.tron.core.archive.startup.StateArchiveStartup;
import org.tron.core.capsule.AccountCapsule;
import org.tron.core.capsule.BlockBalanceTraceCapsule;
import org.tron.core.capsule.BlockCapsule;
import org.tron.core.capsule.BlockCapsule.BlockId;
import org.tron.core.capsule.BytesCapsule;
import org.tron.core.capsule.TransactionCapsule;
import org.tron.core.capsule.TransactionInfoCapsule;
import org.tron.core.capsule.TransactionRetCapsule;
import org.tron.core.capsule.WitnessCapsule;
import org.tron.core.capsule.utils.TransactionUtil;
import org.tron.core.config.Parameter;
import org.tron.core.config.Parameter.ChainConstant;
import org.tron.core.config.args.Args;
import org.tron.core.consensus.ProposalController;
import org.tron.core.db.KhaosDatabase.KhaosBlock;
import org.tron.core.db.accountstate.TrieService;
import org.tron.core.db.accountstate.callback.AccountStateCallBack;
import org.tron.core.db.api.AssetUpdateHelper;
import org.tron.core.db.api.BandwidthPriceHistoryLoader;
import org.tron.core.db.api.EnergyPriceHistoryLoader;
import org.tron.core.db.api.MigrateTurkishKeyHelper;
import org.tron.core.db.api.MoveAbiHelper;
import org.tron.core.db2.ISession;
import org.tron.core.db2.archive.ArchiveDiskRedLine;
import org.tron.core.db2.archive.ArchiveStoreScope;
import org.tron.core.db2.archive.BlockSnapshotMeta;
import org.tron.core.db2.archive.OldValue;
import org.tron.core.db2.archive.checkpoint.StateArchiveAppendFileRuntime;
import org.tron.core.db2.archive.checkpoint.StateArchiveCheckpointMaterializer;
import org.tron.core.db2.archive.checkpoint.StateArchiveHotCheckpointMaterializer;
import org.tron.core.db2.archive.checkpoint.authority.ArchiveFormatAdmissionValidator.Result;
import org.tron.core.db2.archive.history.hot.StateArchiveHotStore;
import org.tron.core.db2.archive.history.store.ArchiveHistoryWriter;
import org.tron.core.db2.archive.query.HistoricalQueryAdmission;
import org.tron.core.db2.archive.query.account.HistoricalAccountAssetBalanceResolver;
import org.tron.core.db2.archive.query.account.HistoricalAccountAssetPrefixResolver;
import org.tron.core.db2.archive.query.account.HistoricalAccountBalanceReader;
import org.tron.core.db2.archive.query.latest.LatestStateGenerationAdapter;
import org.tron.core.db2.archive.query.latest.LatestStateGenerationCoordinatorFactory;
import org.tron.core.db2.archive.query.session.HistoricalQuerySession;
import org.tron.core.db2.archive.query.snapshot.ArchivePointSnapshot;
import org.tron.core.db2.archive.query.snapshot.StateArchiveCheckpointReadSnapshot;
import org.tron.core.db2.archive.runtime.StateArchiveRuntimeOwner;
import org.tron.core.db2.checkpoint.common.CommonCheckpointFile;
import org.tron.core.db2.checkpoint.common.CommonCheckpointHotRecovery;
import org.tron.core.db2.checkpoint.common.CommonCheckpointRecoveryStateAdapter;
import org.tron.core.db2.checkpoint.common.CommonCheckpointRedoCoordinator;
import org.tron.core.db2.checkpoint.common.CommonCheckpointRuntime;
import org.tron.core.db2.checkpoint.common.CommonCheckpointRuntimeAttachment;
import org.tron.core.db2.checkpoint.common.CommonCheckpointRuntimeOwner;
import org.tron.core.db2.checkpoint.common.format.CommonCheckpointBaseline;
import org.tron.core.db2.checkpoint.common.format.CommonCheckpointBaselineFile;
import org.tron.core.db2.checkpoint.common.format.CommonCheckpointFormat;
import org.tron.core.db2.checkpoint.common.materialize.CommonCheckpointMaterializedStore;
import org.tron.core.db2.checkpoint.common.materialize.CommonCheckpointMaterializer;
import org.tron.core.db2.checkpoint.common.materialize.CommonCheckpointTarget;
import org.tron.core.db2.checkpoint.common.payload.CommonCheckpointPayload;
import org.tron.core.db2.core.Chainbase;
import org.tron.core.db2.core.ChainbaseCheckpointMaterializer;
import org.tron.core.db2.core.SnapshotManager;
import org.tron.core.db2.core.metrics.ExecutionAttribution;
import org.tron.core.db2.core.p66.P66LaneStartup;
import org.tron.core.db2.stateroot.PathStateCheckpointMaterializer;
import org.tron.core.db2.stateroot.PathStateLayerLimits;
import org.tron.core.db2.stateroot.PathStatePhysicalOverlayHead;
import org.tron.core.db2.stateroot.PathStatePhysicalStoreSet;
import org.tron.core.db2.stateroot.PathStateRebuildCoordinator.SnapshotIdentity;
import org.tron.core.db2.stateroot.PathStateRoot;
import org.tron.core.db2.stateroot.commitment.PathStateBlockTransition;
import org.tron.core.db2.stateroot.commitment.PathStateCanonicalizer;
import org.tron.core.db2.stateroot.commitment.PathStateCanonicalizer.P66Phase;
import org.tron.core.db2.stateroot.format.PathStateRootMetadata;
import org.tron.core.db2.stateroot.format.PathStateStoreManifest;
import org.tron.core.db2.stateroot.physical.PathStatePhysicalRuntimeAdmission;
import org.tron.core.db2.stateroot.physical.PathStatePhysicalSnapshotHead;
import org.tron.core.db2.stateroot.rebuild.PathStateNativeSnapshotSource;
import org.tron.core.db2.stateroot.runtime.PathStateHead;
import org.tron.core.db2.stateroot.runtime.PathStateRuntimeAttachment;
import org.tron.core.exception.AccountResourceInsufficientException;
import org.tron.core.exception.BadBlockException;
import org.tron.core.exception.BadItemException;
import org.tron.core.exception.BadNumberBlockException;
import org.tron.core.exception.BalanceInsufficientException;
import org.tron.core.exception.ContractExeException;
import org.tron.core.exception.ContractSizeNotEqualToOneException;
import org.tron.core.exception.ContractValidateException;
import org.tron.core.exception.DupTransactionException;
import org.tron.core.exception.EventBloomException;
import org.tron.core.exception.ItemNotFoundException;
import org.tron.core.exception.NonCommonBlockException;
import org.tron.core.exception.ReceiptCheckErrException;
import org.tron.core.exception.TaposException;
import org.tron.core.exception.TooBigTransactionException;
import org.tron.core.exception.TooBigTransactionResultException;
import org.tron.core.exception.TransactionExpirationException;
import org.tron.core.exception.TronError;
import org.tron.core.exception.UnLinkedBlockException;
import org.tron.core.exception.VMIllegalException;
import org.tron.core.exception.ValidateScheduleException;
import org.tron.core.exception.ValidateSignatureException;
import org.tron.core.exception.ZksnarkException;
import org.tron.core.metrics.MetricsKey;
import org.tron.core.metrics.MetricsUtil;
import org.tron.core.service.MortgageService;
import org.tron.core.service.RewardViCalService;
import org.tron.core.services.event.exception.EventException;
import org.tron.core.store.AccountAssetStore;
import org.tron.core.store.AccountIdIndexStore;
import org.tron.core.store.AccountIndexStore;
import org.tron.core.store.AccountStore;
import org.tron.core.store.AssetIssueStore;
import org.tron.core.store.AssetIssueV2Store;
import org.tron.core.store.CodeStore;
import org.tron.core.store.ContractStore;
import org.tron.core.store.DelegatedResourceAccountIndexStore;
import org.tron.core.store.DelegatedResourceStore;
import org.tron.core.store.DelegationStore;
import org.tron.core.store.DynamicPropertiesStore;
import org.tron.core.store.ExchangeStore;
import org.tron.core.store.ExchangeV2Store;
import org.tron.core.store.IncrementalMerkleTreeStore;
import org.tron.core.store.NullifierStore;
import org.tron.core.store.ProposalStore;
import org.tron.core.store.StorageRowStore;
import org.tron.core.store.StoreFactory;
import org.tron.core.store.TransactionHistoryStore;
import org.tron.core.store.TransactionRetStore;
import org.tron.core.store.VotesStore;
import org.tron.core.store.WitnessScheduleStore;
import org.tron.core.store.WitnessStore;
import org.tron.core.utils.TransactionRegister;
import org.tron.protos.Protocol;
import org.tron.protos.Protocol.AccountType;
import org.tron.protos.Protocol.Permission;
import org.tron.protos.Protocol.Transaction;
import org.tron.protos.Protocol.Transaction.Contract;
import org.tron.protos.Protocol.TransactionInfo;
import org.tron.protos.contract.BalanceContract;

@Slf4j(topic = "DB")
@Component
public class Manager {

  private static final int SHIELDED_TRANS_IN_BLOCK_COUNTS = 1;
  private static final String SAVE_BLOCK = "Save block: {}";
  private static final int SLEEP_TIME_OUT = 50;
  private static final int TX_ID_CACHE_SIZE = 100_000;
  private static final int SLEEP_FOR_WAIT_LOCK = 10;
  private static final int PATH_STATE_REBUILD_PAGE_SIZE = 4096;
  private static final int PATH_STATE_REBUILD_MARKET_ENTRY_LIMIT = 1_000_000;
  @Getter
  private ArchiveHistoryWriter archiveHistoryWriter;
  @Getter
  private StateArchiveRuntimeOwner stateArchiveRuntime;
  @Getter
  private PathStateHead pathStateSnapshotHead;
  @Getter
  private PathStateRuntimeAttachment pathStateRuntime;
  @Getter
  private CommonCheckpointRuntimeAttachment commonCheckpointRuntime;
  private StateArchiveAppendFileRuntime stateArchiveAppendMaterializer;
  private boolean stateArchiveServingLive;
  /** Form ON (07 §3.1): any archive feature switch; fixed at init. */
  private boolean archiveFeaturesEnabled;
  private StateArchiveRuntimeOwner.ServingIndexFaultHook stateArchiveServingIndexFaultHook =
      stage -> { };
  private StateArchiveRuntimeOwner.ReadableStateFaultHook stateArchiveReadableStateFaultHook =
      stage -> { };
  private static final int NO_BLOCK_WAITING_LOCK = 0;
  private static final int AUTO_STOP_PREVIEW_COUNT = 3;
  private static final DateTimeFormatter AUTO_STOP_TIME_FORMAT = DateTimeFormatter
      .ofPattern("EEE yyyy-MM-dd HH:mm:ss 'UTC'", Locale.US).withZone(ZoneOffset.UTC);
  private final int shieldedTransInPendingMaxCounts =
      Args.getInstance().getShieldedTransInPendingMaxCounts();
  @Getter
  @Setter
  public boolean eventPluginLoaded = false;
  private int maxTransactionPendingSize = Args.getInstance().getMaxTransactionPendingSize();
  @Getter
  @Autowired
  private TransactionCache transactionCache;
  @Autowired
  private KhaosDatabase khaosDb;
  @Getter
  @Autowired
  private RevokingDatabase revokingStore;
  @Getter
  private SessionOptional session = SessionOptional.instance();
  @Getter
  @Setter
  private boolean isSyncMode;
  @Getter
  private Object forkLock = new Object();
  // map<Long, IncrementalMerkleTree>
  @Getter
  @Setter
  private String netType;
  @Getter
  @Setter
  private ProposalController proposalController;
  @Getter
  @Setter
  private MerkleContainer merkleContainer;
  private ExecutorService validateSignService;
  private String validateSignName = "validate-sign";
  private boolean isRunRePushThread = true;
  private boolean isRunTriggerCapsuleProcessThread = true;
  private BlockingQueue<TransactionCapsule> pushTransactionQueue = new LinkedBlockingQueue<>();
  @Getter
  private Cache<Sha256Hash, Boolean> transactionIdCache = CacheBuilder
      .newBuilder().maximumSize(TX_ID_CACHE_SIZE)
      .expireAfterWrite(1, TimeUnit.HOURS).recordStats().build();
  @Autowired
  private AccountStateCallBack accountStateCallBack;
  @Autowired
  private TrieService trieService;
  private Set<String> ownerAddressSet = new HashSet<>();
  @Getter
  @Autowired
  private MortgageService mortgageService;
  @Autowired
  private Consensus consensus;
  @Autowired
  @Getter
  private ChainBaseManager chainBaseManager;
  // transactions cache
  private BlockingQueue<TransactionCapsule> pendingTransactions;
  @Getter
  private AtomicInteger shieldedTransInPendingCounts = new AtomicInteger(0);
  // transactions popped
  private List<TransactionCapsule> poppedTransactions =
      Collections.synchronizedList(Lists.newArrayList());
  // the capacity is equal to Integer.MAX_VALUE default
  private BlockingQueue<TransactionCapsule> rePushTransactions;
  @Getter
  private BlockingQueue<TriggerCapsule> triggerCapsuleQueue;
  // log filter
  @Autowired
  private FilterCapsuleQueue filterCapsuleQueue;

  @Getter
  private volatile long latestSolidityNumShutDown;
  private long autoStopTime = -1;
  @Getter
  private long lastUsedSolidityNum = -1;
  @Getter
  private int maxFlushCount;

  @Getter
  private final ThreadLocal<Histogram.Timer> blockedTimer = new ThreadLocal<>();

  private AtomicInteger blockWaitLock = new AtomicInteger(0);
  private Object transactionLock = new Object();

  private ExecutorService rePushEs;
  private static final String rePushEsName = "repush";
  private ExecutorService triggerEs;
  private static final String triggerEsName = "event-trigger";

  @Autowired
  private RewardViCalService rewardViCalService;

  /**
   * Cycle thread to rePush Transactions
   */
  private Runnable rePushLoop =
      () -> {
        while (isRunRePushThread) {
          TransactionCapsule tx = null;
          try {
            synchronized (this) {
              tx = getRePushTransactions().peek();
              if (tx != null) {
                pushTransactionQueue.add(tx);
              }
            }
            if (tx != null) {
              this.rePush(tx);
            } else {
              TimeUnit.MILLISECONDS.sleep(SLEEP_TIME_OUT);
            }
          } catch (Throwable ex) {
            if (ex instanceof InterruptedException) {
              Thread.currentThread().interrupt();
            }
            logger.error("Unknown exception happened in rePush loop.", ex);
            if (tx != null) {
              Metrics.counterInc(MetricKeys.Counter.TXS, 1,
                  MetricLabels.Counter.TXS_FAIL, MetricLabels.Counter.TXS_FAIL_ERROR);
            }
            ExitManager.findTronError(ex).ifPresent(e -> {
              throw e;
            });
          } finally {
            if (tx != null) {
              if (getRePushTransactions().remove(tx)) {
                Metrics.gaugeInc(MetricKeys.Gauge.MANAGER_QUEUE, -1,
                    MetricLabels.Gauge.QUEUE_REPUSH);
              }
              pushTransactionQueue.remove(tx);
            }
          }
        }
      };
  private Runnable triggerCapsuleProcessLoop =
      () -> {
        while (isRunTriggerCapsuleProcessThread) {
          try {
            TriggerCapsule triggerCapsule = triggerCapsuleQueue.poll(1, TimeUnit.SECONDS);
            if (triggerCapsule != null) {
              triggerCapsule.processTrigger();
            }
          } catch (InterruptedException ex) {
            logger.info(ex.getMessage());
            Thread.currentThread().interrupt();
          } catch (Throwable throwable) {
            logger.error("Unknown throwable happened in process capsule loop.", throwable);
          }
        }
      };

  private Comparator downComparator = (Comparator<TransactionCapsule>) (o1, o2) -> Long
      .compare(o2.getOrder(), o1.getOrder());

  public WitnessStore getWitnessStore() {
    return chainBaseManager.getWitnessStore();
  }

  public boolean needToUpdateAsset() {
    return getDynamicPropertiesStore().getTokenUpdateDone() == 0L;
  }

  public boolean needToMoveAbi() {
    return getDynamicPropertiesStore().getAbiMoveDone() == 0L;
  }

  private boolean needToLoadEnergyPriceHistory() {
    return getDynamicPropertiesStore().getEnergyPriceHistoryDone() == 0L;
  }

  private boolean needToLoadBandwidthPriceHistory() {
    return getDynamicPropertiesStore().getBandwidthPriceHistoryDone() == 0L;
  }

  public boolean needToSetBlackholePermission() {
    return getDynamicPropertiesStore().getSetBlackholeAccountPermission() == 0L;
  }

  private boolean needToMigrateTurkishKeys() {
    return getDynamicPropertiesStore().getTurkishKeyMigrationDone() == 0L;
  }

  private void resetBlackholeAccountPermission() {
    AccountCapsule blackholeAccount = getAccountStore().getBlackhole();

    byte[] zeroAddress = new byte[21];
    zeroAddress[0] = Wallet.getAddressPreFixByte();
    Permission owner = AccountCapsule
        .createDefaultOwnerPermission(ByteString.copyFrom(zeroAddress));
    blackholeAccount.updatePermissions(owner, null, null);
    getAccountStore().put(blackholeAccount.getAddress().toByteArray(), blackholeAccount);

    getDynamicPropertiesStore().saveSetBlackholePermission(1);
  }

  public DynamicPropertiesStore getDynamicPropertiesStore() {
    return chainBaseManager.getDynamicPropertiesStore();
  }

  public DelegationStore getDelegationStore() {
    return chainBaseManager.getDelegationStore();
  }

  public IncrementalMerkleTreeStore getMerkleTreeStore() {
    return chainBaseManager.getMerkleTreeStore();
  }

  public WitnessScheduleStore getWitnessScheduleStore() {
    return chainBaseManager.getWitnessScheduleStore();
  }

  public DelegatedResourceStore getDelegatedResourceStore() {
    return chainBaseManager.getDelegatedResourceStore();
  }

  public DelegatedResourceAccountIndexStore getDelegatedResourceAccountIndexStore() {
    return chainBaseManager.getDelegatedResourceAccountIndexStore();
  }

  public CodeStore getCodeStore() {
    return chainBaseManager.getCodeStore();
  }

  public ContractStore getContractStore() {
    return chainBaseManager.getContractStore();
  }

  public VotesStore getVotesStore() {
    return chainBaseManager.getVotesStore();
  }

  public ProposalStore getProposalStore() {
    return chainBaseManager.getProposalStore();
  }

  public ExchangeStore getExchangeStore() {
    return chainBaseManager.getExchangeStore();
  }

  public ExchangeV2Store getExchangeV2Store() {
    return chainBaseManager.getExchangeV2Store();
  }

  public StorageRowStore getStorageRowStore() {
    return chainBaseManager.getStorageRowStore();
  }

  public BlockIndexStore getBlockIndexStore() {
    return chainBaseManager.getBlockIndexStore();
  }

  public BlockingQueue<TransactionCapsule> getPendingTransactions() {
    return this.pendingTransactions;
  }

  public List<TransactionCapsule> getPoppedTransactions() {
    return this.poppedTransactions;
  }

  public BlockingQueue<TransactionCapsule> getRePushTransactions() {
    return rePushTransactions;
  }

  public void stopRePushThread() {
    isRunRePushThread = false;
    ExecutorServiceManager.shutdownAndAwaitTermination(rePushEs, rePushEsName);
  }

  public void stopRePushTriggerThread() {
    isRunTriggerCapsuleProcessThread = false;
    ExecutorServiceManager.shutdownAndAwaitTermination(triggerEs, triggerEsName);
  }

  public void stopValidateSignThread() {
    ExecutorServiceManager.shutdownAndAwaitTermination(validateSignService, "validate-sign");
  }

  private ArchiveDiskRedLine archiveDiskRedLine;
  private java.util.concurrent.ScheduledExecutorService archiveDiskMonitor;

  private void initArchiveDiskRedLine(org.tron.core.config.args.Storage storage) {
    java.nio.file.Path output = java.nio.file.Paths.get(Args.getInstance().getOutputDirectory());
    archiveDiskRedLine = new ArchiveDiskRedLine(
        java.util.Arrays.asList(output.resolve(storage.getDbDirectory()),
            output.resolve(storage.getCommonCheckpointDirectory()),
            output.resolve(storage.getPathStateRootDirectory()),
            output.resolve(storage.getStateArchiveDirectory())),
        ArchiveDiskRedLine::usableBytes,
        () -> {
          historicalQueryAdmission.stop();
          org.tron.common.exit.ExitManager.logAndExit(new org.tron.core.exception.TronError(
              "Archive disk redline: refusing new work and shutting down",
              org.tron.core.exception.TronError.ErrCode.STATE_ARCHIVE_INIT));
        });
    archiveDiskRedLine.check();
    ((SnapshotManager) revokingStore).setArchiveWriteAdmission(archiveDiskRedLine::check);
    archiveDiskMonitor = java.util.concurrent.Executors.newSingleThreadScheduledExecutor(task -> {
      Thread thread = new Thread(task, "archive-disk-redline");
      thread.setDaemon(true);
      return thread;
    });
    archiveDiskMonitor.scheduleWithFixedDelay(() -> {
      try {
        archiveDiskRedLine.check();
      } catch (IllegalStateException failure) {
        logger.error(failure.getMessage());
      }
    }, 30, 30, java.util.concurrent.TimeUnit.SECONDS);
  }

  @PostConstruct
  public void init() {
    org.tron.core.config.archive.ArchiveRocksDbPolicy.validate(Args.getInstance().getStorage());
    ChainBaseManager.init(chainBaseManager);
    Message.setDynamicPropertiesStore(this.getDynamicPropertiesStore());
    mortgageService
        .initStore(chainBaseManager.getWitnessStore(), chainBaseManager.getDelegationStore(),
            chainBaseManager.getDynamicPropertiesStore(), chainBaseManager.getAccountStore());
    accountStateCallBack.setChainBaseManager(chainBaseManager);
    trieService.setChainBaseManager(chainBaseManager);
    revokingStore.disable();
    // D3 / 07-B / 07-C: the P66 lane exists only in form ON (or once, recovery-only, for a legacy
    // checkpoint that already contains account-asset redo); form OFF is the upstream path.
    org.tron.core.config.args.Storage startupStorage = Args.getInstance().getStorage();
    archiveFeaturesEnabled = startupStorage.isArchiveFeaturesEnabled();
    if (archiveFeaturesEnabled) {
      org.tron.common.setting.RocksDbThreadBudget.activate(
          org.tron.common.setting.RocksDbSettings.getSettings().getCompactThreads(), 1,
          org.tron.common.setting.RocksDbSettings.getSettings().getCompactThreads(), true);
      initArchiveDiskRedLine(startupStorage);
      NativeMemoryBudget.checkAtStartup(startupStorage, java.nio.file.Paths.get(
          Args.getInstance().getOutputDirectory()));
    }
    P66LaneStartup.Mode p66LaneMode = P66LaneStartup.beforeLegacyCheck(revokingStore,
        chainBaseManager.getAccountAssetStore(), archiveFeaturesEnabled);
    revokingStore.check();
    boolean commonRecoveredEarly = startupStorage.isCommonCheckpointEnabled()
        && java.nio.file.Files.isRegularFile(java.nio.file.Paths.get(
            Args.getInstance().getOutputDirectory()).resolve(
                startupStorage.getCommonCheckpointDirectory()).resolve("COMMON_BASELINE"));
    if (commonRecoveredEarly) {
      initCommonCheckpoint();
    }
    P66LaneStartup.afterLegacyCheck(p66LaneMode, revokingStore,
        chainBaseManager.getAccountAssetStore(), startupStorage.isCommonCheckpointEnabled());
    openStartupMaintenanceLayer(commonRecoveredEarly);
    chainBaseManager.initLowestBlockNumOfReceiptStore();
    transactionCache.initCache();
    rewardViCalService.init();
    this.setProposalController(ProposalController.createInstance(this));
    this.setMerkleContainer(
        merkleContainer.createInstance(chainBaseManager.getMerkleTreeStore(),
            chainBaseManager.getMerkleTreeIndexStore()));
    if (Args.getInstance().isOpenTransactionSort()) {
      this.pendingTransactions = new PriorityBlockingQueue(2000, downComparator);
      this.rePushTransactions = new PriorityBlockingQueue<>(2000, downComparator);
    } else {
      this.pendingTransactions = new LinkedBlockingQueue<>();
      this.rePushTransactions = new LinkedBlockingQueue<>();
    }
    this.triggerCapsuleQueue = new LinkedBlockingQueue<>();
    chainBaseManager.setMerkleContainer(getMerkleContainer());
    chainBaseManager.setMortgageService(mortgageService);
    this.initGenesis();
    try {
      this.khaosDb.start(chainBaseManager.getBlockById(
          getDynamicPropertiesStore().getLatestBlockHeaderHash()));
    } catch (ItemNotFoundException e) {
      logger.error(
          "Can not find Dynamic highest block from DB! \nnumber={} \nhash={}",
          getDynamicPropertiesStore().getLatestBlockHeaderNumber(),
          getDynamicPropertiesStore().getLatestBlockHeaderHash());
      logger.error(
          "Please delete database directory({}) and restart",
          Args.getInstance().getOutputDirectory());
      throw new TronError(e, TronError.ErrCode.KHAOS_DB_INIT);
    } catch (BadItemException e) {
      logger.error("DB data broken {}.", e.getMessage());
      logger.error(
          "Please delete database directory({}) and restart.",
          Args.getInstance().getOutputDirectory());
      throw new TronError(e, TronError.ErrCode.KHAOS_DB_INIT);
    }
    getChainBaseManager().getForkController().init(this.chainBaseManager);

    maintenanceWrites(true);
    if (Args.getInstance().isNeedToUpdateAsset() && needToUpdateAsset()) {
      new AssetUpdateHelper(chainBaseManager).doWork();
    }

    if (needToMoveAbi()) {
      new MoveAbiHelper(chainBaseManager).doWork();
    }

    if (needToLoadEnergyPriceHistory()) {
      new EnergyPriceHistoryLoader(chainBaseManager).doWork();
    }

    if (needToLoadBandwidthPriceHistory()) {
      new BandwidthPriceHistoryLoader(chainBaseManager).doWork();
    }

    if (needToSetBlackholePermission()) {
      resetBlackholeAccountPermission();
    }

    if (needToMigrateTurkishKeys()) {
      new MigrateTurkishKeyHelper(chainBaseManager).doWork();
    }

    //for test only
    chainBaseManager.getDynamicPropertiesStore().updateDynamicStoreByConfig();
    if (startupStorage.isCommonCheckpointEnabled()) {
      consensus.initGenesisSchedule();
    }
    maintenanceWrites(false);

    // init liteFullNode
    initLiteNode();

    if (Args.getInstance().getStorage().isCommonCheckpointEnabled()) {
      if (!commonRecoveredEarly) {
        initCommonCheckpoint();
      }
    } else {
      initStateArchive();
      initPathStateRoot();
    }

    long headNum = chainBaseManager.getDynamicPropertiesStore().getLatestBlockHeaderNumber();
    logger.info("Current headNum is: {}.", headNum);
    boolean isLite = chainBaseManager.isLiteNode();
    logger.info("Node type is: {}.", isLite ? "lite" : "full");
    if (isLite) {
      logger.info("Lite node lowestNum: {}", chainBaseManager.getLowestBlockNum());
    }
    if (revokingStore instanceof SnapshotManager) {
      ((SnapshotManager) revokingStore).settleMaintenanceLayer();
    }
    revokingStore.enable();
    validateSignService = ExecutorServiceManager
        .newFixedThreadPool(validateSignName, Args.getInstance().getValidateSignThreadNum());
    rePushEs = ExecutorServiceManager.newSingleThreadExecutor(rePushEsName, true);
    ExecutorServiceManager.submit(rePushEs, rePushLoop);
    // add contract event listener for subscribing
    if (Args.getInstance().isEventSubscribe()) {
      startEventSubscribing();
      triggerEs = ExecutorServiceManager.newSingleThreadExecutor(triggerEsName, true);
      ExecutorServiceManager.submit(triggerEs, triggerCapsuleProcessLoop);
    }

    //initStoreFactory
    prepareStoreFactory();
    //initActuatorCreator
    ActuatorCreator.init();
    TransactionRegister.registerActuator();
    // init auto-stop
    try {
      initAutoStop();
    } catch (IllegalArgumentException | NoSuchElementException e) {
      logger.error("Auto-stop params error: {}", e.toString());
      throw new TronError(e, TronError.ErrCode.AUTO_STOP_PARAMS);
    }

    maxFlushCount = CommonParameter.getInstance().getStorage().getMaxFlushCount();
  }

  private void initStateArchive() {
    org.tron.core.config.args.Storage storage = Args.getInstance().getStorage();
    Path archiveDirectory = Paths.get(Args.getInstance().getOutputDirectory(),
        storage.getStateArchiveDirectory()).normalize();
    Result admission = StateArchiveStartup.requireAdmitted(storage.isStateArchiveEnabled(),
        archiveDirectory);
    if (!storage.isStateArchiveEnabled()) {
      return;
    }
    if (!(revokingStore instanceof SnapshotManager)) {
      throw new IllegalStateException("State archive requires SnapshotManager");
    }
    try {
      long headNumber = getDynamicPropertiesStore().getLatestBlockHeaderNumber();
      BlockCapsule headBlock = chainBaseManager.getBlockByNum(headNumber);
      BlockSnapshotMeta canonicalHead = BlockSnapshotMeta.forBlock(headNumber,
          getDynamicPropertiesStore().getLatestBlockHeaderHash().getBytes(),
          headBlock.getParentHash().getBytes(), headBlock.getTimeStamp());
      StateArchiveStartup.Attachment attachment = StateArchiveStartup.attach(
          (SnapshotManager) revokingStore, archiveDirectory, storage, getDynamicPropertiesStore(),
          canonicalHead, admission, stateArchiveServingIndexFaultHook,
          stateArchiveReadableStateFaultHook);
      archiveHistoryWriter = attachment.getWriter();
      stateArchiveRuntime = attachment.getRuntime();
      ArchiveDbSizeMetrics.register(archiveDirectory.resolve("serving-index"),
          configuredAuxiliaryEngine(storage.getStateArchiveServingIndexEngine(),
              storage.getDbEngine()).name(), "serving-index");
      BlockSnapshotMeta archiveHead = attachment.getRecoveredHead();
      logger.info("State archive runtime attached: directory={}, head={}, actions={}, engine={}",
          archiveDirectory, archiveHead.getBlockNumber(),
          stateArchiveRuntime.getStartupRecoveryActionCount(),
          configuredAuxiliaryEngine(storage.getStateArchiveServingIndexEngine(),
              storage.getDbEngine()));
    } catch (java.io.IOException | BadItemException | ItemNotFoundException
        | RuntimeException failure) {
      throw new IllegalStateException("Failed to recover State Archive startup", failure);
    }
  }

  /** Installs the fresh-format three-authority runtime before block processing is enabled. */
  private void initCommonCheckpoint() {
    if (!(revokingStore instanceof SnapshotManager)) {
      throw new IllegalStateException("Common checkpoint requires SnapshotManager");
    }
    org.tron.core.config.args.Storage storage = Args.getInstance().getStorage();
    SnapshotManager snapshots = (SnapshotManager) revokingStore;
    Path pathDirectory = Paths.get(Args.getInstance().getOutputDirectory(),
        storage.getPathStateRootDirectory()).normalize();
    Path archiveDirectory = Paths.get(Args.getInstance().getOutputDirectory(),
        storage.getStateArchiveDirectory()).normalize();
    Path checkpointDirectory = Paths.get(Args.getInstance().getOutputDirectory(),
        storage.getCommonCheckpointDirectory()).normalize();
    byte[] formatIdentity = CommonCheckpointFormat.identity();
    org.tron.core.config.args.StorageConfig.StateArchiveAppendFileConfig appendConfig =
        storage.getStateArchiveAppendFileSettings();
    boolean appendEnabled = appendConfig != null && appendConfig.isEnabled();
    Path appendDirectory = archiveDirectory.resolve("history").resolve("v5");
    PathStatePhysicalOverlayHead pathOwner = null;
    CommonCheckpointRuntimeAttachment attachment = null;
    StateArchiveHotStore hotStore = null;
    StateArchiveAppendFileRuntime appendMaterializer = null;
    CommonCheckpointFile openedCheckpointFile = null;
    try {
      PathStateStoreManifest.Engine pathEngine = configuredAuxiliaryEngine(
          storage.getPathStateRootEngine(), storage.getDbEngine());
      PathStateStoreManifest.Engine servingIndexEngine = configuredAuxiliaryEngine(
          storage.getStateArchiveServingIndexEngine(), storage.getDbEngine());
      boolean pathExisted = Files.exists(pathDirectory, LinkOption.NOFOLLOW_LINKS);
      boolean modeAdmitted = pathExisted
          && PathStateCheckpointMaterializer.isCommonModeAdmitted(pathDirectory, formatIdentity);
      CommonCheckpointBaselineFile baselineFile =
          new CommonCheckpointBaselineFile(checkpointDirectory);
      boolean baselineExists = Files.isRegularFile(
          checkpointDirectory.resolve(CommonCheckpointBaselineFile.FILE_NAME),
          LinkOption.NOFOLLOW_LINKS);
      if (baselineExists && !Arrays.equals(baselineFile.load().getFormatIdentity(),
          formatIdentity)) {
        throw new IllegalStateException("Common checkpoint Snapshot semantics differ");
      }
      if (!baselineExists) {
        requireEmptyOrMissing(archiveDirectory, "State Archive");
        if (!pathExisted) {
          requireEmptyOrMissing(checkpointDirectory, "common checkpoint");
          baselineFile.beginBootstrap(formatIdentity);
        } else if (!baselineFile.hasBootstrapIntent(formatIdentity)) {
          requireEmptyOrMissing(checkpointDirectory, "common checkpoint");
          if (!Files.isRegularFile(
              pathDirectory.resolve(PathStateCheckpointMaterializer.CURRENT_FILE),
              LinkOption.NOFOLLOW_LINKS)) {
            throw new IllegalStateException(
                "Common checkpoint existing PathState requires one legacy CURRENT");
          }
        }
      }
      if (!pathExisted) {
        rebuildPathStateRoot(snapshots, pathDirectory, pathEngine);
      } else if (!modeAdmitted && !Files.isRegularFile(
          pathDirectory.resolve(PathStateCheckpointMaterializer.CURRENT_FILE),
          LinkOption.NOFOLLOW_LINKS)
          && !Files.isRegularFile(pathDirectory.resolve(
          PathStateCheckpointMaterializer.COMMON_BASELINE_HEAD_FILE),
          LinkOption.NOFOLLOW_LINKS)) {
        rebuildPathStateRoot(snapshots, pathDirectory, pathEngine);
      }

      PathStateLayerLimits limits = new PathStateLayerLimits(
          storage.getPathStateRootReversibleLayerLimit(),
          storage.getPathStateRootReversibleLayerBytes());
      recoverPendingCommonCheckpoint(snapshots, checkpointDirectory, archiveDirectory,
          pathDirectory, pathEngine, servingIndexEngine,
          storage.getPathStateRootNodeCacheBytes(), formatIdentity, baselineFile, baselineExists,
          modeAdmitted, appendEnabled, appendDirectory, appendConfig);
      chainBaseManager.getAccountAssetStore().finishSnapshotRecovery(snapshots);
      BlockSnapshotMeta canonical = currentCanonicalBlockMeta();
      P66Phase phase = currentPathStatePhase();
      if (modeAdmitted && Files.isRegularFile(
          pathDirectory.resolve(PathStateCheckpointMaterializer.CURRENT_FILE),
          LinkOption.NOFOLLOW_LINKS)) {
        pathOwner = PathStatePhysicalOverlayHead.openCommonCheckpoint(pathDirectory, pathEngine,
            limits, storage.getPathStateRootNodeCacheBytes(),
            storage.getPathStateRootParticipantThreads(), storage.getPathStateRootBranchThreads(),
            storage.getPathStateRootSecondLevelParallelThreshold(),
            formatIdentity, canonical, phase);
      } else {
        pathOwner = modeAdmitted || Files.isRegularFile(pathDirectory.resolve(
            PathStateCheckpointMaterializer.COMMON_BASELINE_HEAD_FILE),
            LinkOption.NOFOLLOW_LINKS)
            ? PathStatePhysicalOverlayHead.openCommonBaseline(pathDirectory, pathEngine, limits,
                storage.getPathStateRootNodeCacheBytes(),
                storage.getPathStateRootParticipantThreads(),
                storage.getPathStateRootBranchThreads(),
                storage.getPathStateRootSecondLevelParallelThreshold())
            : PathStatePhysicalOverlayHead.open(pathDirectory, pathEngine, limits,
                storage.getPathStateRootNodeCacheBytes(),
                storage.getPathStateRootParticipantThreads(),
                storage.getPathStateRootBranchThreads(),
                storage.getPathStateRootSecondLevelParallelThreshold());
      }
      ArchiveDbSizeMetrics.register(pathDirectory, pathEngine.name(),
          pathDirectory.getFileName().toString());

      PathStateRootMetadata initialHead = pathOwner.getHead();
      CommonCheckpointBaseline supplied = new CommonCheckpointBaseline(formatIdentity,
          canonical, initialHead.getStateRoot());
      CommonCheckpointBaseline baseline = baselineExists ? baselineFile.load()
          : baselineFile.openOrCreate(supplied);
      org.tron.core.db2.core.OutOfBlockWriteGuard.markCommonEstablished(checkpointDirectory);
      if (!Arrays.equals(baseline.getFormatIdentity(), formatIdentity)) {
        throw new IllegalStateException("Common checkpoint baseline format differs");
      }
      if (!modeAdmitted) {
        if (!baseline.getHead().equals(canonical)
            || !Arrays.equals(baseline.getStateRoot(), initialHead.getStateRoot())) {
          throw new IllegalStateException(
              "Common checkpoint baseline differs from fresh PathState head");
        }
        pathOwner.admitFreshCommonBaseline(baseline);
        baselineFile.retireBootstrapIntent();
      }

      LatestStateGenerationAdapter latest =
          LatestStateGenerationCoordinatorFactory.createAdapter(snapshots);
      CommonCheckpointMaterializedStore materializedStore =
          new CommonCheckpointMaterializedStore(checkpointDirectory);
      PathStateCheckpointMaterializer pathMaterializer = pathOwner.checkpointMaterializer(
          formatIdentity, baseline, materializedStore);
      org.tron.core.config.args.StorageConfig.StateArchiveHotStoreConfig hotConfig =
          storage.getStateArchiveHotStoreSettings();
      boolean hotEnabled = hotConfig != null && hotConfig.isEnabled();
      PathStateStoreManifest.Engine hotEngine = configuredAuxiliaryEngine(
          hotConfig == null ? null : hotConfig.getEngine(), storage.getDbEngine());
      PathStateStoreManifest.Engine archiveRuntimeEngine = hotEnabled
          ? hotEngine : servingIndexEngine;
      Path hotDirectory = archiveDirectory.resolve("hot");
      if (hotEnabled && !Files.exists(hotDirectory, LinkOption.NOFOLLOW_LINKS)) {
        requireEmptyOrMissing(archiveDirectory, "State Archive v2");
        if (!baseline.getHead().equals(canonical)) {
          throw new IllegalStateException(
              "State Archive Hot DB requires a fresh common checkpoint baseline");
        }
      }
      CommonCheckpointFile checkpointFile = CommonCheckpointFile.openDatabase(
          checkpointDirectory, archiveRuntimeEngine);
      openedCheckpointFile = checkpointFile;
      StateArchiveHotCheckpointMaterializer hotMaterializer = null;
      CommonCheckpointMaterializer archiveMaterializer;
      if (appendEnabled) {
        appendMaterializer = createAppendMaterializer(appendDirectory, formatIdentity,
            archiveRuntimeEngine, baseline, appendConfig,
            checkpointFile.latestCommitted());
        archiveMaterializer = appendMaterializer;
      } else if (hotEnabled) {
        hotStore = StateArchiveHotStore.openOrCreate(hotDirectory, formatIdentity, hotEngine,
            baseline.getHead().getBlockNumber(), baseline.getHead().getBlockHash(), hotConfig);
        hotMaterializer = new StateArchiveHotCheckpointMaterializer(hotStore);
        archiveMaterializer = hotMaterializer;
      } else {
        archiveMaterializer = new StateArchiveCheckpointMaterializer(archiveDirectory,
            formatIdentity, baseline, servingIndexEngine, materializedStore);
      }
      CommonCheckpointRedoCoordinator coordinator = new CommonCheckpointRedoCoordinator(
          checkpointFile,
          new ChainbaseCheckpointMaterializer(checkpointDirectory, formatIdentity,
              snapshots.getDbs(), baseline, materializedStore),
          pathMaterializer, archiveMaterializer);
      int durableBaseGenerations = storage.getCommonCheckpointDurableBaseGenerations();
      coordinator.configureDurableBaseCadence(durableBaseGenerations > 0
          ? durableBaseGenerations : StrictMathWrapper.max(1, storage.getMaxFlushCount()));
      if (storage.isCommonCheckpointPerBatchSync()) {
        coordinator.enablePerBatchConsolidation();
      }
      if (storage.isCommonCheckpointPeriodicSync()) {
        coordinator.enablePeriodicConsolidation(storage.getCommonCheckpointSyncFlushCount(),
            storage.getCommonCheckpointSyncEncodedBytes());
      }
      PathStatePhysicalOverlayHead admittedOwner = pathOwner;
      StateArchiveHotCheckpointMaterializer admittedHotMaterializer = hotMaterializer;
      StateArchiveHotStore admittedHotStore = hotStore;
      StateArchiveAppendFileRuntime admittedAppendMaterializer = appendMaterializer;
      attachment = CommonCheckpointRuntimeAttachment.open(true,
          () -> {
            CommonCheckpointRuntimeOwner owner = new CommonCheckpointRuntimeOwner(coordinator);
            if (admittedAppendMaterializer != null) {
              return new CommonCheckpointRuntime(owner, snapshots.getDbs(), appendDirectory,
                  formatIdentity, archiveRuntimeEngine, latest,
                  admittedOwner::prepareCommonCheckpointRebase, admittedAppendMaterializer);
            }
            if (admittedHotMaterializer == null) {
              return new CommonCheckpointRuntime(owner, snapshots.getDbs(), archiveDirectory,
                  formatIdentity, archiveRuntimeEngine, latest,
                  admittedOwner::prepareCommonCheckpointRebase, materializedStore);
            }
            CommonCheckpointRecoveryStateAdapter recoveryState =
                new CommonCheckpointRecoveryStateAdapter(getDynamicPropertiesStore(),
                    chainBaseManager);
            CommonCheckpointHotRecovery recovery = new CommonCheckpointHotRecovery(checkpointFile,
                recoveryState, recoveryState, admittedHotMaterializer::reconcilePreparedTail);
            return new CommonCheckpointRuntime(owner, snapshots.getDbs(), archiveDirectory,
                formatIdentity, archiveRuntimeEngine, latest,
                admittedOwner::prepareCommonCheckpointRebase, admittedHotMaterializer, recovery);
          });

      canonical = currentCanonicalBlockMeta();
      if (Files.isRegularFile(pathDirectory.resolve(PathStateCheckpointMaterializer.CURRENT_FILE),
          LinkOption.NOFOLLOW_LINKS)
          && (initialHead.getBlockNumber() != canonical.getBlockNumber()
          || !Arrays.equals(initialHead.getBlockHash(), canonical.getBlockHash()))) {
        admittedOwner.synchronizePublishedCheckpoint(formatIdentity, canonical,
            currentPathStatePhase());
      }
      if (Files.isRegularFile(pathDirectory.resolve(PathStateCheckpointMaterializer.CURRENT_FILE),
          LinkOption.NOFOLLOW_LINKS)) {
        if (admittedAppendMaterializer != null) {
          requireAppendCommonPublishedAuthorities(checkpointDirectory, pathDirectory,
              formatIdentity, admittedAppendMaterializer);
        } else if (admittedHotStore == null) {
          requireCommonPublishedAuthorities(checkpointDirectory, archiveDirectory, pathDirectory,
              formatIdentity, servingIndexEngine, materializedStore);
        } else {
          requireHotCommonPublishedAuthorities(checkpointDirectory, pathDirectory,
              formatIdentity, admittedHotStore);
        }
      }
      PathStateRootMetadata recovered = admittedOwner.getHead();
      if (recovered.getBlockNumber() != canonical.getBlockNumber()
          || !Arrays.equals(recovered.getBlockHash(), canonical.getBlockHash())) {
        throw new IllegalStateException(
            "Common checkpoint PathState head differs from recovered Chainbase head");
      }

      snapshots.installCommonCheckpointArchiveCollector(
          StateArchiveCheckpointStartup.collector(snapshots));
      pathStateSnapshotHead = admittedOwner;
      attachPathStateBlockFinalRuntime();
      snapshots.attachCommonCheckpointRuntime(attachment);
      commonCheckpointRuntime = attachment;
      stateArchiveAppendMaterializer = admittedAppendMaterializer;
      if (admittedAppendMaterializer != null) {
        attachment.startServingMonitor(() -> System.currentTimeMillis()
            - chainBaseManager.getDynamicPropertiesStore().getLatestBlockHeaderTimestamp()
            < 60_000);
      }
      if (admittedAppendMaterializer != null
          && appendConfig.isTestOnlyForceServingHandoff()) {
        logger.warn("TEST-ONLY State Archive serving handoff forced at the recovered local "
            + "Common boundary; historical results during catch-up are not reliable");
        updateStateArchiveServingMode(false);
      }
      pathOwner = null;
      attachment = null;
      hotStore = null;
      appendMaterializer = null;
      logger.info("Common checkpoint runtime attached: checkpoint={}, archive={}, path={}, "
              + "head={}, format={}, pathEngine={}, archiveEngine={}", checkpointDirectory,
          archiveDirectory, pathDirectory, canonical.getBlockNumber(), CommonCheckpointFormat.ID,
          pathEngine, archiveRuntimeEngine);
    } catch (java.io.IOException | BadItemException | ItemNotFoundException
        | RuntimeException failure) {
      if (pathStateRuntime != null) {
        try {
          snapshots.detachPathStateRuntime(pathStateRuntime);
          pathStateRuntime.close();
        } catch (java.io.IOException | RuntimeException closeFailure) {
          failure.addSuppressed(closeFailure);
        } finally {
          pathStateRuntime = null;
        }
      }
      pathStateSnapshotHead = null;
      try {
        snapshots.clearCommonCheckpointArchiveCollector();
      } catch (RuntimeException cleanupFailure) {
        failure.addSuppressed(cleanupFailure);
      }
      if (attachment != null) {
        attachment.close();
        hotStore = null;
        appendMaterializer = null;
      }
      if (hotStore != null) {
        try {
          hotStore.close();
        } catch (java.io.IOException closeFailure) {
          failure.addSuppressed(closeFailure);
        }
      }
      if (appendMaterializer != null) {
        try {
          appendMaterializer.close();
        } catch (java.io.IOException closeFailure) {
          failure.addSuppressed(closeFailure);
        }
      }
      if (pathOwner != null) {
        try {
          pathOwner.close();
        } catch (java.io.IOException closeFailure) {
          failure.addSuppressed(closeFailure);
        }
      }
      if (openedCheckpointFile != null) {
        try {
          openedCheckpointFile.close();
        } catch (java.io.IOException closeFailure) {
          failure.addSuppressed(closeFailure);
        }
      }
      throw new IllegalStateException("Failed to recover common checkpoint startup", failure);
    }
  }

  private void openStartupMaintenanceLayer(boolean recovered) {
    DynamicPropertiesStore properties = getDynamicPropertiesStore();
    if (recovered) {
      ((SnapshotManager) revokingStore).openMaintenanceLayer();
      maintenanceWrites(true);
    }
    try {
      properties.applyDeferredConstructorDefaults();
    } finally {
      maintenanceWrites(false);
    }
  }

  private void maintenanceWrites(boolean open) {
    if (revokingStore instanceof SnapshotManager) {
      SnapshotManager snapshots = (SnapshotManager) revokingStore;
      if (open) {
        snapshots.beginMaintenanceWrites();
      } else {
        snapshots.endMaintenanceWrites();
      }
    }
  }

  private void recoverPendingCommonCheckpoint(SnapshotManager snapshots,
      Path checkpointDirectory, Path archiveDirectory, Path pathDirectory,
      PathStateStoreManifest.Engine pathEngine,
      PathStateStoreManifest.Engine archiveEngine, long residentNodeCacheBytes,
      byte[] formatIdentity, CommonCheckpointBaselineFile baselineFile, boolean baselineExists,
      boolean modeAdmitted, boolean appendEnabled, Path appendDirectory,
      org.tron.core.config.args.StorageConfig.StateArchiveAppendFileConfig appendConfig)
      throws java.io.IOException {
    if (!Files.exists(checkpointDirectory.resolve("COMMON_CHECKPOINT"), LinkOption.NOFOLLOW_LINKS)
        && !Files.exists(checkpointDirectory.resolve("redo"), LinkOption.NOFOLLOW_LINKS)) {
      return;
    }
    try (CommonCheckpointFile checkpointFile = CommonCheckpointFile.openDatabase(
        checkpointDirectory, archiveEngine)) {
      if (!checkpointFile.isPresent() && checkpointFile.retained().isEmpty()) {
        return;
      }
      if (!baselineExists || !modeAdmitted) {
        throw new java.io.IOException(
            "Common checkpoint WAL requires an admitted PathState baseline");
      }
      CommonCheckpointBaseline baseline = baselineFile.load();
      CommonCheckpointMaterializedStore materializedStore =
          new CommonCheckpointMaterializedStore(checkpointDirectory);
      CommonCheckpointMaterializer archiveRecovery = appendEnabled
          ? createAppendMaterializer(appendDirectory, formatIdentity, archiveEngine, baseline,
              appendConfig, checkpointFile.latestCommitted())
          : new StateArchiveCheckpointMaterializer(archiveDirectory, formatIdentity, baseline,
              archiveEngine, materializedStore);
      try (PathStateCheckpointMaterializer.RecoverySession pathRecovery =
          PathStateCheckpointMaterializer.openRecovery(pathDirectory, pathEngine,
              residentNodeCacheBytes, formatIdentity, baseline, materializedStore);
          CommonCheckpointMaterializer admittedArchive = archiveRecovery;
          CommonCheckpointRedoCoordinator coordinator = new CommonCheckpointRedoCoordinator(
              checkpointFile,
              new ChainbaseCheckpointMaterializer(checkpointDirectory, formatIdentity,
                  snapshots.getDbs(), baseline, materializedStore),
              pathRecovery.getMaterializer(),
              admittedArchive)) {
        if (Args.getInstance().getStorage().isCommonCheckpointPerBatchSync()) {
          coordinator.enablePerBatchConsolidation();
        }
        if (Args.getInstance().getStorage().isCommonCheckpointPeriodicSync()) {
          coordinator.enablePeriodicConsolidation(
              Args.getInstance().getStorage().getCommonCheckpointSyncFlushCount(),
              Args.getInstance().getStorage().getCommonCheckpointSyncEncodedBytes());
        }
        CommonCheckpointRedoCoordinator.RecoveryAction action = coordinator.recover();
        logger.info("Common checkpoint startup redo completed before PathState open: action={}",
            action);
      }
    }
  }

  private StateArchiveAppendFileRuntime createAppendMaterializer(Path appendDirectory,
      byte[] formatIdentity, PathStateStoreManifest.Engine archiveEngine,
      CommonCheckpointBaseline baseline,
      org.tron.core.config.args.StorageConfig.StateArchiveAppendFileConfig appendConfig,
      CommonCheckpointPayload recoveryPayload)
      throws java.io.IOException {
    return StateArchiveCheckpointStartup.createAppendMaterializer(appendDirectory, formatIdentity,
        archiveEngine, baseline, appendConfig, recoveryPayload, getDynamicPropertiesStore(),
        chainBaseManager);
  }

  private BlockSnapshotMeta currentCanonicalBlockMeta()
      throws BadItemException, ItemNotFoundException {
    long number = getDynamicPropertiesStore().getLatestBlockHeaderNumber();
    BlockCapsule block = chainBaseManager.getBlockByNum(number);
    return BlockSnapshotMeta.forBlock(number,
        getDynamicPropertiesStore().getLatestBlockHeaderHash().getBytes(),
        block.getParentHash().getBytes(), block.getTimeStamp());
  }

  private P66Phase currentPathStatePhase() {
    long value = getDynamicPropertiesStore().getAllowAccountAssetOptimizationFromRoot();
    if (value != 0L && value != 1L) {
      throw new IllegalStateException("Common checkpoint P66 phase is invalid");
    }
    return value == 0L ? P66Phase.P66_OFF : P66Phase.P66_ON;
  }

  private static void requireCommonPublishedAuthorities(Path checkpointDirectory,
      Path archiveDirectory, Path pathDirectory, byte[] formatIdentity,
      PathStateStoreManifest.Engine engine,
      CommonCheckpointMaterializedStore materializedStore) throws java.io.IOException {
    ChainbaseCheckpointMaterializer.PublishedHead chain =
        ChainbaseCheckpointMaterializer.loadPublishedHead(checkpointDirectory, formatIdentity);
    PathStateCheckpointMaterializer.PublishedHead path =
        PathStateCheckpointMaterializer.loadPublishedHead(pathDirectory, formatIdentity);
    CommonCheckpointTarget archive =
        StateArchiveCheckpointMaterializer.loadPublishedTarget(archiveDirectory, formatIdentity,
            engine, materializedStore);
    BlockSnapshotMeta last = archive.getLastBlock();
    if (chain.getEpoch() != last.getEpoch() || path.getEpoch() != last.getEpoch()
        || chain.getBlockNumber() != last.getBlockNumber()
        || path.getBlockNumber() != last.getBlockNumber()
        || !Arrays.equals(chain.getBlockHash(), last.getBlockHash())
        || !Arrays.equals(path.getBlockHash(), last.getBlockHash())
        || !Arrays.equals(chain.getPayloadDigest(), archive.getPayloadDigest())
        || !Arrays.equals(path.getPayloadDigest(), archive.getPayloadDigest())
        || !Arrays.equals(chain.getStateRoot(), archive.getStateRoot())
        || !Arrays.equals(path.getStateRoot(), archive.getStateRoot())) {
      throw new java.io.IOException("Common checkpoint published authorities differ");
    }
  }

  private static void requireHotCommonPublishedAuthorities(Path checkpointDirectory,
      Path pathDirectory, byte[] formatIdentity, StateArchiveHotStore hotStore)
      throws java.io.IOException {
    ChainbaseCheckpointMaterializer.PublishedHead chain =
        ChainbaseCheckpointMaterializer.loadPublishedHead(checkpointDirectory, formatIdentity);
    PathStateCheckpointMaterializer.PublishedHead path =
        PathStateCheckpointMaterializer.loadPublishedHead(pathDirectory, formatIdentity);
    Optional<byte[]> hotTarget = hotStore.getPublishedTargetDigest();
    if (!hotTarget.isPresent()
        || chain.getEpoch() != path.getEpoch()
        || chain.getBlockNumber() != path.getBlockNumber()
        || chain.getBlockNumber() != hotStore.getCommittedHead()
        || !Arrays.equals(chain.getBlockHash(), path.getBlockHash())
        || !Arrays.equals(chain.getBlockHash(), hotStore.getCommittedHeadHash())
        || !Arrays.equals(chain.getPayloadDigest(), path.getPayloadDigest())
        || !Arrays.equals(chain.getPayloadDigest(), hotTarget.get())
        || !Arrays.equals(chain.getStateRoot(), path.getStateRoot())) {
      throw new java.io.IOException("Hot common checkpoint published authorities differ");
    }
  }

  private static void requireAppendCommonPublishedAuthorities(Path checkpointDirectory,
      Path pathDirectory, byte[] formatIdentity,
      StateArchiveAppendFileRuntime materializer) throws java.io.IOException {
    ChainbaseCheckpointMaterializer.PublishedHead chain =
        ChainbaseCheckpointMaterializer.loadPublishedHead(checkpointDirectory, formatIdentity);
    PathStateCheckpointMaterializer.PublishedHead path =
        PathStateCheckpointMaterializer.loadPublishedHead(pathDirectory, formatIdentity);
    CommonCheckpointTarget archive = materializer
        .loadPublishedTargetIfPresent().orElseThrow(() ->
            new java.io.IOException("Append-file Archive readable target is missing"));
    BlockSnapshotMeta last = archive.getLastBlock();
    if (chain.getEpoch() != last.getEpoch() || path.getEpoch() != last.getEpoch()
        || chain.getBlockNumber() != last.getBlockNumber()
        || path.getBlockNumber() != last.getBlockNumber()
        || !Arrays.equals(chain.getBlockHash(), last.getBlockHash())
        || !Arrays.equals(path.getBlockHash(), last.getBlockHash())
        || !Arrays.equals(chain.getPayloadDigest(), archive.getPayloadDigest())
        || !Arrays.equals(path.getPayloadDigest(), archive.getPayloadDigest())
        || !Arrays.equals(chain.getStateRoot(), archive.getStateRoot())
        || !Arrays.equals(path.getStateRoot(), archive.getStateRoot())) {
      throw new java.io.IOException("Append-file common checkpoint authorities differ");
    }
  }

  private static void requireEmptyOrMissing(Path directory, String label)
      throws java.io.IOException {
    if (!Files.exists(directory, LinkOption.NOFOLLOW_LINKS)) {
      return;
    }
    if (!Files.isDirectory(directory, LinkOption.NOFOLLOW_LINKS)) {
      throw new java.io.IOException(label + " path is not a directory");
    }
    try (java.util.stream.Stream<Path> entries = Files.list(directory)) {
      if (entries.findAny().isPresent()) {
        throw new java.io.IOException(label + " fresh directory is not empty");
      }
    }
  }

  private static PathStateStoreManifest.Engine configuredAuxiliaryEngine(String configured,
      String fallback) {
    String selected = configured == null ? fallback : configured;
    if (selected == null) {
      return PathStateStoreManifest.Engine.ROCKSDB;
    }
    try {
      return PathStateStoreManifest.Engine.valueOf(selected.trim().toUpperCase(Locale.ROOT));
    } catch (IllegalArgumentException failure) {
      throw new IllegalStateException("Unsupported auxiliary database engine: " + selected,
          failure);
    }
  }

  private void initPathStateRoot() {
    org.tron.core.config.args.Storage storage = Args.getInstance().getStorage();
    if (!storage.isPathStateRootEnabled()) {
      try {
        PathStatePhysicalRuntimeAdmission.inspect(false, null, null);
      } catch (java.io.IOException impossible) {
        throw new IllegalStateException("Disabled path-state admission failed", impossible);
      }
      return;
    }
    Path directory = Paths.get(Args.getInstance().getOutputDirectory(),
        storage.getPathStateRootDirectory()).normalize();
    PathStateHead recovered = null;
    try {
      PathStateStoreManifest.Engine engine = configuredAuxiliaryEngine(
          storage.getPathStateRootEngine(), storage.getDbEngine());
      PathStatePhysicalRuntimeAdmission.Result admission =
          PathStatePhysicalRuntimeAdmission.inspect(true, directory, engine);
      if (admission.getStatus()
          == PathStatePhysicalRuntimeAdmission.Status.REBUILD_REQUIRED) {
        if (!(revokingStore instanceof SnapshotManager)) {
          throw new IllegalStateException("Path-state rebuild requires SnapshotManager");
        }
        rebuildPathStateRoot((SnapshotManager) revokingStore, directory, engine);
        admission = PathStatePhysicalRuntimeAdmission.inspect(true, directory, engine);
      }
      if (admission.getStatus()
          != PathStatePhysicalRuntimeAdmission.Status.CURRENT_CANDIDATE) {
        throw new IllegalStateException(
            "Path-state startup requires a completed admitted rebuild");
      }
      PathStateLayerLimits limits = new PathStateLayerLimits(
          storage.getPathStateRootReversibleLayerLimit(),
          storage.getPathStateRootReversibleLayerBytes());
      recovered = storage.isPathStateRootVolatileSnapshotBenchmark()
          ? PathStatePhysicalOverlayHead.open(directory, engine, limits,
              storage.getPathStateRootNodeCacheBytes(),
              storage.getPathStateRootParticipantThreads(),
              storage.getPathStateRootBranchThreads(),
              storage.getPathStateRootSecondLevelParallelThreshold())
          : PathStatePhysicalSnapshotHead.open(directory, engine, limits);
      PathStateRootMetadata recoveredHead = recovered.getHead();
      if (recoveredHead.getBlockNumber()
          != getDynamicPropertiesStore().getLatestBlockHeaderNumber()
          || !Arrays.equals(recoveredHead.getBlockHash(),
          getDynamicPropertiesStore().getLatestBlockHeaderHash().getBytes())) {
        throw new IllegalStateException(
            "Path-state CURRENT differs from the persisted Chainbase head");
      }
      pathStateSnapshotHead = recovered;
      ArchiveDbSizeMetrics.register(directory, engine.name(),
          directory.getFileName().toString());
      attachPathStateBlockFinalRuntime();
      logger.info("Path-state current root attached: directory={}, head={}, engine={}, "
              + "volatileSnapshotBenchmark={}, asyncPrepareBenchmark={}, nodeCacheBytes={}, "
              + "participantThreads={}, branchThreads={}",
          directory,
          recoveredHead.getBlockNumber(), engine,
          storage.isPathStateRootVolatileSnapshotBenchmark(),
          storage.isPathStateRootAsyncPrepareBenchmark(),
          storage.getPathStateRootNodeCacheBytes(), storage.getPathStateRootParticipantThreads(),
          storage.getPathStateRootBranchThreads());
      recovered = null;
    } catch (java.io.IOException | RuntimeException failure) {
      pathStateSnapshotHead = null;
      if (recovered != null) {
        try {
          recovered.close();
        } catch (java.io.IOException closeFailure) {
          failure.addSuppressed(closeFailure);
        }
      }
      throw new IllegalStateException("Failed to recover path-state startup", failure);
    }
  }

  private void attachPathStateBlockFinalRuntime() throws java.io.IOException {
    if (!(revokingStore instanceof SnapshotManager)) {
      throw new IllegalStateException("Path-state block-final capture requires SnapshotManager");
    }
    AccountAssetStore accountAssetStore = chainBaseManager.getAccountAssetStore();
    if (accountAssetStore == null) {
      throw new IllegalStateException(
          "Path-state block-final capture requires account-asset Store");
    }
    org.tron.core.db2.stateroot.commitment.PathStateTransitionCollector collector =
        new org.tron.core.db2.archive.history.write.PhysicalSnapshotPathStateCollector();
    org.tron.core.config.args.Storage storage = Args.getInstance().getStorage();
    PathStateRuntimeAttachment attachment = storage.isCommonCheckpointEnabled()
        ? PathStateRuntimeAttachment.commonCheckpoint(collector, pathStateSnapshotHead)
        : storage.isPathStateRootAsyncPrepareBenchmark()
        ? PathStateRuntimeAttachment.deferred(collector, this::advancePathStateRoot,
            this::flushPathStateBaseThrough,
            transition -> pathStateSnapshotHead.preview(transition),
            (meta, transition) -> pathStateSnapshotHead.prepareSnapshotDelta(meta, transition))
        : new PathStateRuntimeAttachment(collector, this::advancePathStateRoot,
            this::flushPathStateBaseThrough,
            transition -> pathStateSnapshotHead.preview(transition),
            (meta, transition) -> pathStateSnapshotHead.prepareSnapshotDelta(meta, transition));
    attachment.synchronizeReadyHead(pathStateSnapshotHead.getHead());
    ((SnapshotManager) revokingStore).attachPathStateRuntime(attachment);
    pathStateRuntime = attachment;
  }

  private void advancePathStateRoot(PathStateBlockTransition transition)
      throws java.io.IOException {
    PathStateHead owner = pathStateSnapshotHead;
    if (owner == null) {
      throw new java.io.IOException("Path-state snapshot owner is unavailable");
    }
    owner.advance(transition);
  }

  private void flushPathStateBaseThrough(long blockNumber, byte[] blockHash)
      throws java.io.IOException {
    PathStateHead owner = pathStateSnapshotHead;
    if (owner == null) {
      throw new java.io.IOException("Path-state snapshot owner is unavailable");
    }
    owner.flushBaseThrough(blockNumber, blockHash);
  }

  private void rebuildPathStateRoot(SnapshotManager snapshotManager, Path directory,
      PathStateStoreManifest.Engine engine) throws java.io.IOException {
    boolean accountAssetRegistered = snapshotManager.getDbs().stream()
        .anyMatch(database -> "account-asset".equals(database.getDbName()));
    if (!accountAssetRegistered) {
      throw new java.io.IOException(
          "Path-state rebuild requires the AccountAsset Snapshot participant");
    }
    try (PathStateNativeSnapshotSource source = PathStateNativeSnapshotSource.acquire(
        snapshotManager, java.util.Collections.emptyMap(), this::readPathStateSnapshotIdentity,
        PATH_STATE_REBUILD_PAGE_SIZE, PATH_STATE_REBUILD_MARKET_ENTRY_LIMIT)) {
      SnapshotIdentity identity = source.identity();
      PathStateRootMetadata metadata;
      try (PathStatePhysicalStoreSet stores = PathStatePhysicalStoreSet.open(directory,
          new PathStateCanonicalizer().participantScope(), engine)) {
        PathStateRoot rebuilt = stores.ingestAndBuild(source);
        metadata = PathStateRootMetadata.base(identity.getBlockNumber(), identity.getBlockHash(),
            identity.getParentHash(), identity.getTimestamp(), identity.getPhase(),
            stores.getFormatDigest(), rebuilt.rootHash(), source.sourceIdentityDigest());
        stores.publishCurrent(metadata);
      }
      logger.info("Path-state initial root rebuilt: directory={}, head={}, entries={}",
          directory, metadata.getBlockNumber(), "exact-27");
    }
  }

  private SnapshotIdentity readPathStateSnapshotIdentity() throws java.io.IOException {
    DynamicPropertiesStore dynamic = getDynamicPropertiesStore();
    long blockNumber = dynamic.getLatestBlockHeaderNumber();
    try {
      BlockCapsule block = chainBaseManager.getBlockByNum(blockNumber);
      byte[] blockHash = dynamic.getLatestBlockHeaderHash().getBytes();
      long timestamp = dynamic.getLatestBlockHeaderTimestamp();
      if (block.getNum() != blockNumber
          || !Arrays.equals(block.getBlockId().getBytes(), blockHash)
          || block.getTimeStamp() != timestamp) {
        throw new java.io.IOException(
            "Path-state rebuild block differs from persisted Chainbase head");
      }
      long allowAssetOptimization = dynamic.getAllowAccountAssetOptimizationFromRoot();
      if (allowAssetOptimization != 0 && allowAssetOptimization != 1) {
        throw new java.io.IOException("Path-state rebuild P66 phase is invalid");
      }
      P66Phase phase = allowAssetOptimization == 0 ? P66Phase.P66_OFF : P66Phase.P66_ON;
      return new SnapshotIdentity(blockNumber, blockHash, block.getParentHash().getBytes(),
          timestamp, phase);
    } catch (BadItemException | ItemNotFoundException failure) {
      throw new java.io.IOException("Path-state rebuild cannot resolve canonical head", failure);
    }
  }

  public HistoricalAccountBalanceReader.Result getArchiveAccountBalance(long blockNumber,
      byte[] address) throws ItemNotFoundException, BadItemException {
    CommonCheckpointRuntimeAttachment common = commonCheckpointRuntime;
    if (common != null) {
      try (StateArchiveCheckpointReadSnapshot snapshot = common.pinPoint(blockNumber)) {
        return HistoricalAccountBalanceReader.read(snapshot, address);
      } catch (java.io.IOException failure) {
        throw new org.tron.core.db2.archive.ArchivePersistenceException(
            "Failed to read common-checkpoint historical account snapshot", failure);
      }
    }
    StateArchiveRuntimeOwner runtime = stateArchiveRuntime;
    if (runtime == null) {
      throw new IllegalStateException("Experimental state archive is disabled");
    }
    try (org.tron.core.db2.archive.query.ArchiveRuntimeQueryGate.Lease lease =
        runtime.pinHistoricalState(blockNumber)) {
      return HistoricalAccountBalanceReader.read(lease.getSnapshot(), address);
    } catch (java.io.IOException failure) {
      throw new org.tron.core.db2.archive.ArchivePersistenceException(
          "Failed to read request-owned historical account snapshot", failure);
    }
  }

  public boolean isArchiveHistoricalQueryEnabled() {
    return stateArchiveRuntime != null || commonCheckpointRuntime != null;
  }

  private final HistoricalQueryAdmission historicalQueryAdmission = new HistoricalQueryAdmission();

  /** Opens one canonical request-owned exact-27 historical query view. */
  public HistoricalQuerySession openArchiveHistoricalQuery(long blockNumber,
      byte[] expectedBlockHash) throws ItemNotFoundException, BadItemException {
    return StateArchiveQuerySessions.open(blockNumber, expectedBlockHash, historicalQueryAdmission,
        chainBaseManager, () -> stateArchiveRuntime, () -> commonCheckpointRuntime);
  }

  /** Measures the current experimental exact-only serving index at its readable fixed point. */
  public StateArchiveRuntimeOwner.ServingIndexInspection inspectArchiveServingIndex() {
    StateArchiveRuntimeOwner runtime = stateArchiveRuntime;
    if (runtime == null) {
      throw new IllegalStateException("Experimental state archive is disabled");
    }
    try {
      return runtime.inspectServingIndex();
    } catch (java.io.IOException failure) {
      throw new org.tron.core.db2.archive.ArchivePersistenceException(
          "Failed to inspect State Archive serving index", failure);
    }
  }

  /** Resolves one P66-aware historical TRC10 balance from a single request generation. */
  public HistoricalAccountAssetBalanceResolver.Result getArchiveAccountAssetBalance(
      long blockNumber, byte[] address, String tokenId) {
    try (ArchivePointSnapshot snapshot = pinArchivePoint(blockNumber)) {
      return new HistoricalAccountAssetBalanceResolver().resolve(snapshot, address, tokenId);
    } catch (java.io.IOException failure) {
      throw new org.tron.core.db2.archive.ArchivePersistenceException(
          "Failed to resolve request-owned historical AccountAsset snapshot", failure);
    }
  }

  /** Resolves one bounded P66-aware historical TRC10 balance prefix per request generation. */
  public HistoricalAccountAssetPrefixResolver.Result getArchiveAccountAssets(
      long blockNumber, byte[] address, HistoricalAccountAssetPrefixResolver.Limits limits) {
    StateArchiveRuntimeOwner runtime = stateArchiveRuntime;
    if (commonCheckpointRuntime != null) {
      throw new UnsupportedOperationException(
          "Common-checkpoint Archive supports exact point reads only");
    }
    if (runtime == null) {
      throw new IllegalStateException("Experimental state archive is disabled");
    }
    try (org.tron.core.db2.archive.query.ArchiveRuntimeQueryGate.Lease lease =
        runtime.pinHistoricalState(blockNumber)) {
      return new HistoricalAccountAssetPrefixResolver().resolve(
          lease.getSnapshot(), address, limits);
    } catch (java.io.IOException failure) {
      throw new org.tron.core.db2.archive.ArchivePersistenceException(
          "Failed to resolve request-owned historical AccountAsset prefix", failure);
    }
  }

  /** Reads one physical key from an exact versioned State Store at a historical block. */
  public OldValue getArchiveStateValue(long blockNumber, String dbName, byte[] physicalRawKey) {
    if (!ArchiveStoreScope.isStateDatabase(dbName)) {
      throw new IllegalArgumentException("Not a versioned archive state database: " + dbName);
    }
    Objects.requireNonNull(physicalRawKey, "physicalRawKey");
    try (ArchivePointSnapshot snapshot = pinArchivePoint(blockNumber)) {
      return snapshot.get(dbName, physicalRawKey);
    } catch (java.io.IOException failure) {
      throw new org.tron.core.db2.archive.ArchivePersistenceException(
          "Failed to read request-owned historical State Store snapshot", failure);
    }
  }

  /** Tests one physical key without opening range or cross-Store iteration semantics. */
  public boolean hasArchiveStateValue(long blockNumber, String dbName, byte[] physicalRawKey) {
    return getArchiveStateValue(blockNumber, dbName, physicalRawKey).isPresent();
  }

  private ArchivePointSnapshot pinArchivePoint(long blockNumber) throws java.io.IOException {
    CommonCheckpointRuntimeAttachment common = commonCheckpointRuntime;
    if (common != null) {
      return common.pinPoint(blockNumber);
    }
    StateArchiveRuntimeOwner legacy = stateArchiveRuntime;
    if (legacy == null) {
      throw new IllegalStateException("Experimental state archive is disabled");
    }
    return legacy.pinHistoricalState(blockNumber);
  }

  /**
   * init genesis block.
   */
  public void initGenesis() {
    chainBaseManager.initGenesis();
    BlockCapsule genesisBlock = chainBaseManager.getGenesisBlock();

    if (chainBaseManager.containBlock(genesisBlock.getBlockId())) {
      Args.getInstance().setChainId(genesisBlock.getBlockId().toString());
    } else {
      if (chainBaseManager.hasBlocks()) {
        String msg = String.format("Genesis block modify, please delete database directory(%s) and "
                + "restart.", Args.getInstance().getOutputDirectory());
        throw new TronError(msg, TronError.ErrCode.GENESIS_BLOCK_INIT);
      } else {
        logger.info("Create genesis block.");
        Args.getInstance().setChainId(genesisBlock.getBlockId().toString());

        chainBaseManager.getBlockStore().put(genesisBlock.getBlockId().getBytes(), genesisBlock);
        chainBaseManager.getBlockIndexStore().put(genesisBlock.getBlockId());

        logger.info(SAVE_BLOCK, genesisBlock);
        // init Dynamic Properties Store
        chainBaseManager.getDynamicPropertiesStore().saveLatestBlockHeaderNumber(0);
        chainBaseManager.getDynamicPropertiesStore().saveLatestBlockHeaderHash(
            genesisBlock.getBlockId().getByteString());
        chainBaseManager.getDynamicPropertiesStore().saveLatestBlockHeaderTimestamp(
            genesisBlock.getTimeStamp());
        this.initAccount();
        this.initWitness();
        this.khaosDb.start(genesisBlock);
        this.updateRecentBlock(genesisBlock);
        initAccountHistoryBalance();
      }
    }
  }

  /**
   * save account into database.
   */
  public void initAccount() {
    final CommonParameter parameter = CommonParameter.getInstance();
    final GenesisBlock genesisBlockArg = parameter.getGenesisBlock();
    genesisBlockArg
        .getAssets()
        .forEach(
            account -> {
              account.setAccountType("Normal"); // to be set in conf
              final AccountCapsule accountCapsule =
                  new AccountCapsule(
                      account.getAccountName(),
                      ByteString.copyFrom(account.getAddress()),
                      account.getAccountType(),
                      account.getBalance());
              chainBaseManager.getAccountStore().put(account.getAddress(), accountCapsule);
              chainBaseManager.getAccountIdIndexStore().put(accountCapsule);
              chainBaseManager.getAccountIndexStore().put(accountCapsule);
            });
  }

  public void initAccountHistoryBalance() {
    BlockCapsule genesis = chainBaseManager.getGenesisBlock();
    BlockBalanceTraceCapsule genesisBlockBalanceTraceCapsule =
        new BlockBalanceTraceCapsule(genesis);
    List<TransactionCapsule> transactionCapsules = genesis.getTransactions();
    for (TransactionCapsule transactionCapsule : transactionCapsules) {
      BalanceContract.TransferContract transferContract = transactionCapsule.getTransferContract();
      BalanceContract.TransactionBalanceTrace.Operation operation =
          BalanceContract.TransactionBalanceTrace.Operation.newBuilder()
              .setOperationIdentifier(0)
              .setAddress(transferContract.getToAddress())
              .setAmount(transferContract.getAmount())
              .build();

      BalanceContract.TransactionBalanceTrace transactionBalanceTrace =
          BalanceContract.TransactionBalanceTrace.newBuilder()
              .setTransactionIdentifier(transactionCapsule.getTransactionId().getByteString())
              .setType(TransferContract.name())
              .setStatus(SUCCESS.name())
              .addOperation(operation)
              .build();
      genesisBlockBalanceTraceCapsule.addTransactionBalanceTrace(transactionBalanceTrace);

      chainBaseManager.getAccountTraceStore().recordBalanceWithBlock(
          transferContract.getToAddress().toByteArray(), 0, transferContract.getAmount());
    }

    chainBaseManager.getBalanceTraceStore()
        .put(Longs.toByteArray(0), genesisBlockBalanceTraceCapsule);
  }

  /**
   * save witnesses into database.
   */
  private void initWitness() {
    final CommonParameter commonParameter = Args.getInstance();
    final GenesisBlock genesisBlockArg = commonParameter.getGenesisBlock();
    genesisBlockArg
        .getWitnesses()
        .forEach(
            key -> {
              byte[] keyAddress = key.getAddress();
              ByteString address = ByteString.copyFrom(keyAddress);

              final AccountCapsule accountCapsule;
              if (!chainBaseManager.getAccountStore().has(keyAddress)) {
                accountCapsule = new AccountCapsule(ByteString.EMPTY,
                    address, AccountType.AssetIssue, 0L);
              } else {
                accountCapsule = chainBaseManager.getAccountStore().getUnchecked(keyAddress);
              }
              accountCapsule.setIsWitness(true);
              chainBaseManager.getAccountStore().put(keyAddress, accountCapsule);

              final WitnessCapsule witnessCapsule =
                  new WitnessCapsule(address, key.getVoteCount(), key.getUrl());
              witnessCapsule.setIsJobs(true);
              chainBaseManager.getWitnessStore().put(keyAddress, witnessCapsule);
            });
  }

  /**
   * init auto-stop, check params
   */
  private void initAutoStop() {
    final long headNum = chainBaseManager.getHeadBlockNum();
    final long headTime = chainBaseManager.getHeadBlockTimeStamp();
    final long exitHeight = CommonParameter.getInstance().getShutdownBlockHeight();
    final long exitCount = CommonParameter.getInstance().getShutdownBlockCount();
    final CronExpression blockTime = Args.getInstance().getShutdownBlockTime();

    if (exitHeight > 0 && exitHeight < headNum) {
      throw new IllegalArgumentException(
          String.format("shutDownBlockHeight %d is less than headNum %d", exitHeight, headNum));
    }

    if (exitCount == 0) {
      throw new IllegalArgumentException(
          String.format("shutDownBlockCount %d is less than 1", exitCount));
    }

    if (blockTime != null) {
      List<Date> matches = nextCronMatches(blockTime, headTime);
      if (matches.isEmpty()) {
        throw new IllegalArgumentException(
            String.format("shutDownBlockTime %s is illegal", blockTime));
      }
      autoStopTime = matches.get(0).getTime();
      logger.info("Auto-stop: shutDownBlockTime {}, head block time {}, next cron matches {}. "
              + "The target is the first block at or after the first match.",
          blockTime, formatAutoStopTime(new Date(headTime)),
          matches.stream().map(this::formatAutoStopTime).collect(Collectors.toList()));
    }

    if (exitHeight > 0 && exitCount > 0) {
      throw new IllegalArgumentException(
          String.format("shutDownBlockHeight %d and shutDownBlockCount %d set both",
              exitHeight, exitCount));
    }

    if (exitHeight > 0 && blockTime != null) {
      throw new IllegalArgumentException(
          String.format("shutDownBlockHeight %d and shutDownBlockTime %s set both",
              exitHeight, blockTime));
    }

    if (exitCount > 0 && blockTime != null) {
      throw new IllegalArgumentException(
          String.format("shutDownBlockCount %d and shutDownBlockTime %s set both",
              exitCount, blockTime));
    }

    if (exitHeight == headNum && (!Args.getInstance().isP2pDisable())) {
      logger.info("Auto-stop hit: shutDownBlockHeight: {}, currentHeaderNum: {}, exit now",
          exitHeight, headNum);
      System.exit(0);
    }

    if (exitCount > 0) {
      CommonParameter.getInstance().setShutdownBlockHeight(headNum + exitCount);
    }
    // init
    latestSolidityNumShutDown = CommonParameter.getInstance().getShutdownBlockHeight();
  }

  private List<Date> nextCronMatches(CronExpression cron, long headTime) {
    List<Date> matches = new ArrayList<>(AUTO_STOP_PREVIEW_COUNT);
    Date next = new Date(headTime);
    for (int i = 0; i < AUTO_STOP_PREVIEW_COUNT; i++) {
      next = cron.getNextValidTimeAfter(next);
      if (next == null) {
        break;
      }
      matches.add(next);
    }
    return matches;
  }

  private String formatAutoStopTime(Date time) {
    return AUTO_STOP_TIME_FORMAT.format(time.toInstant());
  }

  public AccountStore getAccountStore() {
    return chainBaseManager.getAccountStore();
  }

  public AccountAssetStore getAccountAssetStore() {
    return chainBaseManager.getAccountAssetStore();
  }

  public AccountIndexStore getAccountIndexStore() {
    return chainBaseManager.getAccountIndexStore();
  }

  void validateTapos(TransactionCapsule transactionCapsule) throws TaposException {
    byte[] refBlockHash = transactionCapsule.getInstance()
        .getRawData().getRefBlockHash().toByteArray();
    byte[] refBlockNumBytes = transactionCapsule.getInstance()
        .getRawData().getRefBlockBytes().toByteArray();
    try {
      byte[] blockHash = chainBaseManager.getRecentBlockStore().get(refBlockNumBytes).getData();
      if (!Arrays.equals(blockHash, refBlockHash)) {
        String str = String.format(
            "Tapos failed, different block hash, %s, %s , recent block %s, "
                + "solid block %s head block %s",
            ByteArray.toLong(refBlockNumBytes), Hex.toHexString(refBlockHash),
            Hex.toHexString(blockHash),
            chainBaseManager.getSolidBlockId().getString(),
            chainBaseManager.getHeadBlockId().getString());
        throw new TaposException(str);
      }
    } catch (ItemNotFoundException e) {
      String str = String
          .format("Tapos failed, block not found, ref block %s, %s , solid block %s head block %s",
              ByteArray.toLong(refBlockNumBytes), Hex.toHexString(refBlockHash),
              chainBaseManager.getSolidBlockId().getString(),
              chainBaseManager.getHeadBlockId().getString());
      throw new TaposException(str);
    }
  }

  void validateCommon(TransactionCapsule transactionCapsule)
      throws TransactionExpirationException, TooBigTransactionException {
    boolean optimizeTxs = !transactionCapsule.isInBlock() || chainBaseManager
        .getDynamicPropertiesStore().allowConsensusLogicOptimization();
    if (optimizeTxs) {
      transactionCapsule.removeRedundantRet();
      long generalBytesSize =
          transactionCapsule.getInstance().toBuilder().clearRet().build().getSerializedSize()
              + Constant.MAX_RESULT_SIZE_IN_TX + Constant.MAX_RESULT_SIZE_IN_TX;
      if (generalBytesSize > TRANSACTION_MAX_BYTE_SIZE) {
        throw new TooBigTransactionException(String.format(
            "Too big transaction with result, TxId %s, the size is %d bytes, maxTxSize %d",
            transactionCapsule.getTransactionId(), generalBytesSize, TRANSACTION_MAX_BYTE_SIZE));
      }
    }
    if (transactionCapsule.getData().length > Constant.TRANSACTION_MAX_BYTE_SIZE) {
      throw new TooBigTransactionException(String.format(
          "Too big transaction, TxId %s, the size is %d bytes, maxTxSize %d",
          transactionCapsule.getTransactionId(), transactionCapsule.getData().length,
          TRANSACTION_MAX_BYTE_SIZE));
    }
    long transactionExpiration = transactionCapsule.getExpiration();
    long headBlockTime = chainBaseManager.getHeadBlockTimeStamp();
    if (transactionCapsule.isInBlock()
        && chainBaseManager.getDynamicPropertiesStore().allowConsensusLogicOptimization()) {
      transactionCapsule.checkExpiration(chainBaseManager.getNextBlockSlotTime());
    }
    if (transactionExpiration <= headBlockTime
        || transactionExpiration > headBlockTime + Constant.MAXIMUM_TIME_UNTIL_EXPIRATION) {
      throw new TransactionExpirationException(
          String.format(
          "Transaction expiration, transaction expiration time is %d, but headBlockTime is %d",
              transactionExpiration, headBlockTime));
    }
  }

  void validateDup(TransactionCapsule transactionCapsule) throws DupTransactionException {
    if (containsTransaction(transactionCapsule)) {
      throw new DupTransactionException(String.format("dup trans : %s ",
          transactionCapsule.getTransactionId()));
    }
  }

  private boolean containsTransaction(TransactionCapsule transactionCapsule) {
    return containsTransaction(transactionCapsule.getTransactionId().getBytes());
  }


  private boolean containsTransaction(byte[] transactionId) {
    if (transactionCache != null && !transactionCache.has(transactionId)) {
      // using the bloom filter only determines non-existent transaction
      return false;
    }

    return chainBaseManager.getTransactionStore()
        .has(transactionId);
  }

  /**
   * push transaction into pending.
   */
  public boolean pushTransaction(final TransactionCapsule trx)
      throws ValidateSignatureException, ContractValidateException, ContractExeException,
      AccountResourceInsufficientException, DupTransactionException, TaposException,
      TooBigTransactionException, TransactionExpirationException,
      ReceiptCheckErrException, VMIllegalException, TooBigTransactionResultException {

    if (trx.hasAuths()) {
      throw new ContractValidateException("Transaction auths are not supported.");
    }

    if (trx.isAccountCreateNonNormalType()) {
      throw new ContractValidateException(
          "AccountCreateContract only supports the Normal account type.");
    }

    if (isShieldedTransaction(trx.getInstance()) && !chainBaseManager.getDynamicPropertiesStore()
        .supportShieldedTransaction()) {
      throw new ContractValidateException("ShieldedTransferContract is not supported.");
    }

    if (isExchangeTransaction(trx.getInstance())) {
      throw new ContractValidateException("ExchangeTransactionContract is rejected");
    }

    pushTransactionQueue.add(trx);
    Metrics.gaugeInc(MetricKeys.Gauge.MANAGER_QUEUE, 1,
        MetricLabels.Gauge.QUEUE_QUEUED);
    try {
      if (!trx.validateSignature(chainBaseManager.getAccountStore(),
          chainBaseManager.getDynamicPropertiesStore())) {
        throw new ValidateSignatureException(String.format("trans sig validate failed, id: %s",
            trx.getTransactionId()));
      }

      synchronized (transactionLock) {
        while (true) {
          try {
            if (isBlockWaitingLock()) {
              TimeUnit.MILLISECONDS.sleep(SLEEP_FOR_WAIT_LOCK);
            } else {
              break;
            }
          } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            logger.debug("The wait has been interrupted.");
          }
        }
        synchronized (this) {
          if (isShieldedTransaction(trx.getInstance())
                  && shieldedTransInPendingCounts.get() >= shieldedTransInPendingMaxCounts) {
            return false;
          }
          // A transaction flushes at most up to the solidified height. Past the auto-stop height,
          // only block pushes may move the persisted height, so the transaction is rejected
          // before it can step over the target.
          long stopHeight = latestSolidityNumShutDown;
          if (stopHeight > 0
              && getDynamicPropertiesStore().getLatestSolidifiedBlockNum() > stopHeight
              && getDynamicPropertiesStore().getLatestBlockHeaderNumberFromDB() <= stopHeight) {
            return false;
          }
          if (!session.valid()) {
            session.setValue(revokingStore.buildSession());
          }

          try (ISession tmpSession = revokingStore.buildSession()) {
            processTransaction(trx, null);
            trx.setTrxTrace(null);
            pendingTransactions.add(trx);
            Metrics.gaugeInc(MetricKeys.Gauge.MANAGER_QUEUE, 1,
                    MetricLabels.Gauge.QUEUE_PENDING);
            tmpSession.merge();
          }
          if (isShieldedTransaction(trx.getInstance())) {
            shieldedTransInPendingCounts.incrementAndGet();
          }
        }
      }
    } finally {
      if (pushTransactionQueue.remove(trx)) {
        Metrics.gaugeInc(MetricKeys.Gauge.MANAGER_QUEUE, -1,
            MetricLabels.Gauge.QUEUE_QUEUED);
      }
    }
    return true;
  }

  public void consumeMultiSignFee(TransactionCapsule trx, TransactionTrace trace)
      throws AccountResourceInsufficientException {
    if (trx.getInstance().getSignatureCount() > 1) {
      long fee = getDynamicPropertiesStore().getMultiSignFee();
      boolean disableJavaLangMath = getDynamicPropertiesStore().disableJavaLangMath();
      List<Contract> contracts = trx.getInstance().getRawData().getContractList();
      for (Contract contract : contracts) {
        byte[] address = TransactionCapsule.getOwner(contract);
        AccountCapsule accountCapsule = getAccountStore().get(address);
        try {
          if (accountCapsule != null) {
            adjustBalance(getAccountStore(), accountCapsule, -fee, disableJavaLangMath);

            if (getDynamicPropertiesStore().supportBlackHoleOptimization()) {
              getDynamicPropertiesStore().burnTrx(fee);
            } else {
              adjustBalance(getAccountStore(), this.getAccountStore().getBlackhole(), +fee,
                  disableJavaLangMath);
            }
          }
        } catch (BalanceInsufficientException e) {
          throw new AccountResourceInsufficientException(
              String.format("account %s insufficient balance[%d] to multiSign",
                  StringUtil.encode58Check(address), fee));
        }
      }

      trace.getReceipt().setMultiSignFee(fee);
    }
  }

  public void consumeMemoFee(TransactionCapsule trx, TransactionTrace trace)
      throws AccountResourceInsufficientException {
    if (trx.getInstance().getRawData().getData().isEmpty()) {
      // no memo
      return;
    }

    long fee = getDynamicPropertiesStore().getMemoFee();
    if (fee == 0) {
      return;
    }
    boolean disableJavaLangMath = getDynamicPropertiesStore().disableJavaLangMath();
    List<Contract> contracts = trx.getInstance().getRawData().getContractList();
    for (Contract contract : contracts) {
      byte[] address = TransactionCapsule.getOwner(contract);
      AccountCapsule accountCapsule = getAccountStore().get(address);
      try {
        if (accountCapsule != null) {
          adjustBalance(getAccountStore(), accountCapsule, -fee, disableJavaLangMath);

          if (getDynamicPropertiesStore().supportBlackHoleOptimization()) {
            getDynamicPropertiesStore().burnTrx(fee);
          } else {
            adjustBalance(getAccountStore(), this.getAccountStore().getBlackhole(), +fee,
                disableJavaLangMath);
          }
        }
      } catch (BalanceInsufficientException e) {
        throw new AccountResourceInsufficientException(
            String.format("account %s insufficient balance[%d] to memo fee",
                StringUtil.encode58Check(address), fee));
      }
    }

    trace.getReceipt().setMemoFee(fee);
  }

  public void consumeBandwidth(TransactionCapsule trx, TransactionTrace trace)
      throws ContractValidateException, AccountResourceInsufficientException,
      TooBigTransactionResultException, TooBigTransactionException {
    BandwidthProcessor processor = new BandwidthProcessor(chainBaseManager);
    processor.consume(trx, trace);
  }


  /**
   * when switch fork need erase blocks on fork branch.
   */
  public void eraseBlock() {
    session.reset();
    try {
      BlockCapsule oldHeadBlock = chainBaseManager.getBlockById(
          getDynamicPropertiesStore().getLatestBlockHeaderHash());
      logger.info("Start to erase block: {}.", oldHeadBlock);
      khaosDb.pop();
      revokingStore.fastPop();
      rewindPathStateRootAfterPop();
      logger.info("End to erase block: {}.", oldHeadBlock);
      if (autoStopTime > 0 && oldHeadBlock.getNum() <= latestSolidityNumShutDown) {
        latestSolidityNumShutDown = -1;
      }
      oldHeadBlock.getTransactions().forEach(tc -> {
        if (isMultiSignTransaction(tc.getInstance())) {
          ownerAddressSet.add(ByteArray.toHexString(tc.getOwnerAddress()));
        }
        poppedTransactions.add(new TransactionCapsule(tc.getInstance()));
      });
      Metrics.gaugeInc(MetricKeys.Gauge.MANAGER_QUEUE, oldHeadBlock.getTransactions().size(),
          MetricLabels.Gauge.QUEUE_POPPED);

    } catch (ItemNotFoundException | BadItemException e) {
      logger.warn(e.getMessage(), e);
    }
  }

  /** Keeps the non-consensus path-state head aligned after Chainbase owns a successful pop. */
  private void rewindPathStateRootAfterPop() {
    PathStateHead owner = pathStateSnapshotHead;
    if (owner == null) {
      return;
    }
    long canonicalNumber = getDynamicPropertiesStore().getLatestBlockHeaderNumber();
    byte[] canonicalHash = getDynamicPropertiesStore().getLatestBlockHeaderHash().getBytes();
    try {
      PathStateRootMetadata rewound = owner.rewindTo(canonicalNumber, canonicalHash);
      PathStateRuntimeAttachment runtime = pathStateRuntime;
      if (runtime != null) {
        runtime.synchronizeReadyHead(rewound);
      }
    } catch (java.io.IOException | RuntimeException failure) {
      PathStateRuntimeAttachment runtime = pathStateRuntime;
      if (runtime != null) {
        runtime.failAt(PathStateRuntimeAttachment.FailureStage.REORG,
            canonicalNumber, canonicalHash, failure);
      }
      logger.error("Path-state short-reorg rewind failed after canonical block pop", failure);
    }
  }

  private void applyBlock(BlockCapsule block) throws ContractValidateException,
      ContractExeException, ValidateSignatureException, AccountResourceInsufficientException,
      TransactionExpirationException, TooBigTransactionException, DupTransactionException,
      TaposException, ValidateScheduleException, ReceiptCheckErrException,
      VMIllegalException, TooBigTransactionResultException,
      ZksnarkException, BadBlockException, EventBloomException {
    applyBlock(block, block.getTransactions());
  }

  private void applyBlock(BlockCapsule block, List<TransactionCapsule> txs)
      throws ContractValidateException, ContractExeException, ValidateSignatureException,
      AccountResourceInsufficientException, TransactionExpirationException,
      TooBigTransactionException, DupTransactionException, TaposException,
      ValidateScheduleException, ReceiptCheckErrException, VMIllegalException,
      TooBigTransactionResultException, ZksnarkException, BadBlockException, EventBloomException {
    long startedNanos = System.nanoTime();
    processBlock(block, txs);
    long processedNanos = System.nanoTime();
    chainBaseManager.getBlockStore().put(block.getBlockId().getBytes(), block);
    chainBaseManager.getBlockIndexStore().put(block.getBlockId());
    if (block.getTransactions().size() != 0) {
      chainBaseManager.getTransactionRetStore()
          .put(ByteArray.fromLong(block.getNum()), block.getResult());
    }
    long storedNanos = System.nanoTime();

    updateFork(block);
    long forkUpdatedNanos = System.nanoTime();
    logger.info("ApplyBlock outer stages: head={}, processMs={}, storeMs={}, forkMs={}, totalMs={}",
        block.getNum(), elapsedMillis(startedNanos, processedNanos),
        elapsedMillis(processedNanos, storedNanos),
        elapsedMillis(storedNanos, forkUpdatedNanos),
        elapsedMillis(startedNanos, forkUpdatedNanos));
    if (autoStopTime > 0 && latestSolidityNumShutDown <= 0
        && block.getTimeStamp() >= autoStopTime) {
      latestSolidityNumShutDown = block.getNum();
    }
    if (System.currentTimeMillis() - block.getTimeStamp() >= 60_000) {
      revokingStore.setMaxFlushCount(maxFlushCount);
      CronExpression shutdownBlockTime = Args.getInstance().getShutdownBlockTime();
      if (shutdownBlockTime != null) {
        Date nextStopTime = shutdownBlockTime.getNextValidTimeAfter(
            new Date(block.getTimeStamp() - maxFlushCount * 1000 * 3L));
        if (nextStopTime != null && nextStopTime.compareTo(new Date(block.getTimeStamp())) <= 0) {
          revokingStore.setMaxFlushCount(SnapshotManager.DEFAULT_MIN_FLUSH_COUNT);
        }
      }
      if (latestSolidityNumShutDown > 0 && latestSolidityNumShutDown - block.getNum()
          <= maxFlushCount) {
        revokingStore.setMaxFlushCount(SnapshotManager.DEFAULT_MIN_FLUSH_COUNT);
      }
    } else {
      revokingStore.setMaxFlushCount(SnapshotManager.DEFAULT_MIN_FLUSH_COUNT);
      CommonCheckpointRuntimeAttachment common = commonCheckpointRuntime;
      if (common != null) {
        common.requestFastServingCatchUp();
      }
    }
  }

  private static final class BlockApplyMetrics {
    private static final Histogram DURATION = Histogram.build()
        .name("tron_block_apply_stage_seconds")
        .help("Session opening including checkpoint, or block execution, in successful blocks.")
        .labelNames("stage").register();
  }

  /**
   * Ends a canonical block session. Form OFF is the upstream {@code ISession.commit()} (07-B, D3):
   * no block metadata, no P66 materialization, no derived artifacts. Form ON runs the block-final
   * pipeline.
   */
  private void commitBlockSession(ISession blockSession, BlockCapsule block) {
    if (!archiveFeaturesEnabled) {
      blockSession.commit();
      return;
    }
    finalizeBlockSession(blockSession, block);
  }

  private void finalizeBlockSession(ISession blockSession, BlockCapsule block) {
    byte[] carriedRoot = block.getStateRoot();
    blockSession.finalizeBlock(BlockSnapshotMeta.forBlock(
        block.getNum(), block.getBlockId().getBytes(), block.getParentHash().getBytes(),
        block.getTimeStamp()), stages -> {
          stages.normalizeSnapshot();
          stages.startBlockDiff();
          stages.buildPathState();
          stages.completeArtifacts();
          storeMissingPathStateRoot(block);
          stages.commitSession();
        });
    // Header diagnosis is observational and must remain after the commit handoff.  It must not
    // become a second state-root publication path or be used as proof that checkpoint flush has
    // completed.
    diagnosePathStateHeader(block, carriedRoot);
  }

  /** Stores optional local metadata in the same reversible block layer, after full execution. */
  private void storeMissingPathStateRoot(BlockCapsule block) {
    if (block.getStateRoot().length != 0 || pathStateRuntime == null
        || pathStateSnapshotHead == null) {
      return;
    }
    byte[] blockHash = block.getBlockId().getBytes();
    if (!pathStateRuntime.isReadyForHeaderDiagnostic(block.getNum(), blockHash)) {
      return;
    }
    byte[] root;
    try {
      PathStateRootMetadata local = pathStateSnapshotHead.getHead();
      if (local.getBlockNumber() != block.getNum()
          || !Arrays.equals(local.getBlockHash(), blockHash)) {
        return;
      }
      root = local.getStateRoot();
      if (root == null || root.length != 32) {
        return;
      }
    } catch (java.io.IOException | RuntimeException unavailable) {
      logger.warn("Path-state local root unavailable for block storage", unavailable);
      return;
    }
    // BlockStore is not a state-root participant. Its replacement stays in this block's
    // Snapshot; neither the captured state mutations nor the signed raw header change.
    BlockCapsule stored = new BlockCapsule(block.getInstance());
    stored.setStateRoot(root);
    chainBaseManager.getBlockStore().put(blockHash, stored);
    block.setStateRoot(root);
  }

  private void diagnosePathStateHeader(BlockCapsule block, byte[] carriedRoot) {
    PathStateRuntimeAttachment runtime = pathStateRuntime;
    if (runtime == null) {
      return;
    }
    byte[] blockHash = block.getBlockId().getBytes();
    boolean carriedRootUsable = carriedRoot != null && carriedRoot.length == 32;
    boolean ready = runtime.isReadyForHeaderDiagnostic(block.getNum(), blockHash);
    byte[] localRoot = null;
    boolean ownerRead = false;
    long ownerReadStartedNanos = System.nanoTime();
    try {
      PathStateHead owner = pathStateSnapshotHead;
      if (carriedRootUsable && ready && owner != null) {
        ownerRead = true;
        PathStateRootMetadata local = owner.getHead();
        if (local.getBlockNumber() == block.getNum()
            && Arrays.equals(local.getBlockHash(), blockHash)) {
          localRoot = local.getStateRoot();
        }
      }
    } catch (java.io.IOException | RuntimeException diagnosticFailure) {
      logger.warn("Path-state local root unavailable for header diagnostic", diagnosticFailure);
    }
    long ownerReadMicros = TimeUnit.NANOSECONDS.toMicros(
        System.nanoTime() - ownerReadStartedNanos);
    runtime.diagnoseHeader(block.getNum(), blockHash, carriedRoot, localRoot);
    logger.info("Path-state header diagnostic access: head={}, ownerRead={}, "
            + "skippedNotReady={}, carriedRootUsable={}, ownerReadMicros={}",
        block.getNum(), ownerRead, !ready, carriedRootUsable, ownerReadMicros);
  }

  private void switchFork(BlockCapsule newHead)
      throws ValidateSignatureException, ContractValidateException, ContractExeException,
      ValidateScheduleException, AccountResourceInsufficientException, TaposException,
      TooBigTransactionException, TooBigTransactionResultException, DupTransactionException,
      TransactionExpirationException, NonCommonBlockException, ReceiptCheckErrException,
      VMIllegalException, ZksnarkException, BadBlockException, EventBloomException {

    MetricsUtil.meterMark(MetricsKey.BLOCKCHAIN_FORK_COUNT);
    Metrics.counterInc(MetricKeys.Counter.BLOCK_FORK, 1, MetricLabels.ALL);

    Pair<LinkedList<KhaosBlock>, LinkedList<KhaosBlock>> binaryTree;
    try {
      binaryTree =
          khaosDb.getBranch(
              newHead.getBlockId(), getDynamicPropertiesStore().getLatestBlockHeaderHash());
    } catch (NonCommonBlockException e) {
      Metrics.counterInc(MetricKeys.Counter.BLOCK_FORK, 1, MetricLabels.FAIL);
      MetricsUtil.meterMark(MetricsKey.BLOCKCHAIN_FAIL_FORK_COUNT);
      logger.info(
          "This is not the most recent common ancestor, "
              + "need to remove all blocks in the fork chain.");
      KhaosBlock tmp = khaosDb.getMiniStore().getByHash(newHead.getBlockId());
      while (tmp != null) {
        khaosDb.removeBlk(tmp.getId());
        tmp = khaosDb.getMiniStore().getByHash(tmp.getParentHash());
      }

      throw e;
    }

    if (CollectionUtils.isNotEmpty(binaryTree.getValue())) {
      long ancestorNum = binaryTree.getValue().peekLast().getNum() - 1;
      long solidifiedNum = getDynamicPropertiesStore().getLatestSolidifiedBlockNum();
      if (ancestorNum < solidifiedNum) {
        Metrics.counterInc(MetricKeys.Counter.BLOCK_FORK, 1, MetricLabels.FAIL);
        MetricsUtil.meterMark(MetricsKey.BLOCKCHAIN_FAIL_FORK_COUNT);
        binaryTree.getKey().forEach(block -> khaosDb.removeBlk(block.getId()));
        khaosDb.setHead(binaryTree.getValue().peekFirst());
        throw new BadBlockException(String.format(
            "Fork common ancestor %d is below solidified block %d", ancestorNum, solidifiedNum));
      }
      while (!getDynamicPropertiesStore()
          .getLatestBlockHeaderHash()
          .equals(binaryTree.getValue().peekLast().getParentHash())) {
        if (EventPluginLoader.getInstance().getVersion() == 0) {
          reOrgContractTrigger();
          reOrgBlockTrigger();
        }
        reOrgLogsFilter();
        eraseBlock();
      }
    }

    if (CollectionUtils.isNotEmpty(binaryTree.getKey())) {
      List<KhaosBlock> first = new ArrayList<>(binaryTree.getKey());
      Collections.reverse(first);
      Sha256Hash parentHash = first.get(0).getParentHash();
      for (KhaosBlock item : first) {
        try (ISession tmpSession = revokingStore.buildSession()) {
          BlockCapsule forkBlock = item.getId().equals(newHead.getBlockId())
              ? newHead : item.getBlk();
          if (!forkBlock.validateSignature(
              getDynamicPropertiesStore(), getAccountStore())) {
            throw new ValidateSignatureException(
                "switch fork: block " + item.getNum() + " signature invalid");
          }
          // The new branch is applied on a rewound, diverged state where account permissions
          // may have changed, so a cached signature-verification result is no longer
          // trustworthy. Clear it to force every transaction to re-validate its signature
          // against the fork-chain state.
          for (TransactionCapsule tx : forkBlock.getTransactions()) {
            tx.setVerified(false);
          }
          applyBlock(forkBlock.setSwitch(true));
          commitBlockSession(tmpSession, forkBlock);
          item.commit(forkBlock);
        } catch (Exception switchException) {
          Metrics.counterInc(MetricKeys.Counter.BLOCK_FORK, 1, MetricLabels.FAIL);
          MetricsUtil.meterMark(MetricsKey.BLOCKCHAIN_FAIL_FORK_COUNT);

          logger.warn("Failed to switch fork at block {}, restoring previous chain.",
              item.getId().getString(), switchException);

          first.stream()
              .filter(block -> !block.isProcessed())
              .forEach(block -> khaosDb.removeBlk(block.getId()));

          while (!getDynamicPropertiesStore()
              .getLatestBlockHeaderHash()
              .equals(parentHash)) {
            eraseBlock();
          }

          khaosDb.setHead(khaosDb.getMiniStore().getByHash(parentHash));

          List<KhaosBlock> second = new ArrayList<>(binaryTree.getValue());
          Collections.reverse(second);
          for (KhaosBlock khaosBlock : second) {
            try (ISession tmpSession = revokingStore.buildSession()) {
              applyBlock(khaosBlock.getBlk().setSwitch(true));
              commitBlockSession(tmpSession, khaosBlock.getBlk());
              khaosDb.setHead(khaosBlock);
            } catch (Exception restoreException) {
              restoreException.addSuppressed(switchException);
              logger.error("Failed to restore previous chain at block {}.",
                  khaosBlock.getId().getString(), restoreException);
              throw restoreException;
            }
          }
          throw switchException;
        }
      }
      // only reached when the whole new branch applied cleanly; a failed switch rethrows above
      khaosDb.setHead(binaryTree.getKey().peekFirst());
      reApplyBlockEvents(first);
    }

  }

  private boolean isSameSig(TransactionCapsule tx1, TransactionCapsule tx2) {
    if (tx1 == null || tx2 == null) {
      return false;
    }

    if (tx1.getInstance().getSignatureCount() != tx2.getInstance().getSignatureCount()) {
      return false;
    }

    boolean flag = true;
    for (int i = 0; i < tx1.getInstance().getSignatureCount(); i++) {
      ByteString sig1 = tx1.getInstance().getSignature(i);
      ByteString sig2 = tx2.getInstance().getSignature(i);
      if (!sig1.equals(sig2)) {
        flag = false;
        break;
      }
    }

    return flag;
  }

  public List<TransactionCapsule> getVerifyTxs(BlockCapsule block) {

    if (pendingTransactions.size() == 0) {
      return block.getTransactions();
    }

    List<TransactionCapsule> txs = new ArrayList<>();
    Map<String, TransactionCapsule> txMap = new HashMap<>();
    Set<String> multiAddresses = new HashSet<>(ownerAddressSet);

    pendingTransactions.forEach(capsule -> {
      String txId = Hex.toHexString(capsule.getTransactionId().getBytes());
      if (isMultiSignTransaction(capsule.getInstance())) {
        String address = Hex.toHexString(capsule.getOwnerAddress());
        multiAddresses.add(address);
      } else {
        txMap.put(txId, capsule);
      }
    });

    block.getTransactions().forEach(capsule -> {
      String address = Hex.toHexString(capsule.getOwnerAddress());
      String txId = Hex.toHexString(capsule.getTransactionId().getBytes());
      TransactionCapsule pendingTx = txMap.get(txId);
      if (multiAddresses.contains(address) || pendingTx == null || !pendingTx.isVerified()
          || !isSameSig(capsule, pendingTx)) {
        txs.add(capsule);
      } else {
        capsule.setVerified(true);
      }
    });

    return txs;
  }

  /**
   * Save a block. Untrusted callers must first use network prevalidation to check its timestamp,
   * transaction structure and Merkle root. Check witness signatures before broadcast as well.
   * Received block witness authorization is checked against committed state before admission.
   */
  public void pushBlock(final BlockCapsule block)
      throws ValidateSignatureException, ContractValidateException, ContractExeException,
      UnLinkedBlockException, ValidateScheduleException, AccountResourceInsufficientException,
      TaposException, TooBigTransactionException, TooBigTransactionResultException,
      DupTransactionException, TransactionExpirationException,
      BadNumberBlockException, BadBlockException, NonCommonBlockException,
      ReceiptCheckErrException, VMIllegalException, ZksnarkException, EventBloomException {
    pushBlock(block, false);
  }

  /** Saves a block while preserving the explicit network sync/live source transition. */
  public void pushBlock(final BlockCapsule block, boolean syncSource)
      throws ValidateSignatureException, ContractValidateException, ContractExeException,
      UnLinkedBlockException, ValidateScheduleException, AccountResourceInsufficientException,
      TaposException, TooBigTransactionException, TooBigTransactionResultException,
      DupTransactionException, TransactionExpirationException,
      BadNumberBlockException, BadBlockException, NonCommonBlockException,
      ReceiptCheckErrException, VMIllegalException, ZksnarkException, EventBloomException {
    if (archiveDiskRedLine != null) {
      archiveDiskRedLine.check();
    }
    setBlockWaitLock(true);
    try {
      synchronized (this) {
        updateStateArchiveServingMode(syncSource);
        Metrics.histogramObserve(blockedTimer.get());
        blockedTimer.remove();
        long headerNumber = getDynamicPropertiesStore().getLatestBlockHeaderNumber();
        if (block.getNum() <= headerNumber && khaosDb.containBlockInMiniStore(block.getBlockId())) {
          logger.info("Block {} is already exist.", block.getBlockId().getString());
          return;
        }
        final Histogram.Timer timer = Metrics.histogramStartTimer(
                MetricKeys.Histogram.BLOCK_PUSH_LATENCY);
        long start = System.currentTimeMillis();
        long startedNanos = System.nanoTime();
        List<TransactionCapsule> txs = getVerifyTxs(block);
        long verifiedNanos = System.nanoTime();
        logger.info("Block num: {}, re-push-size: {}, pending-size: {}, "
                        + "block-tx-size: {}, verify-tx-size: {}",
                block.getNum(), rePushTransactions.size(), pendingTransactions.size(),
                block.getTransactions().size(), txs.size());

        try (PendingManager pm = new PendingManager(this)) {

          if (!block.generatedByMyself) {
            // Pending changes have been reset; use committed witness permissions for admission.
            // switchFork also verifies admitted fork blocks against their own parent state.
            if (!block.validateSignature(getDynamicPropertiesStore(), getAccountStore())) {
              throw new ValidateSignatureException(
                  "block " + block.getNum() + " signature invalid");
            }
            consensus.receiveBlock(block);
          }

          if (block.getTransactions().stream()
                  .filter(tran -> isShieldedTransaction(tran.getInstance()))
                  .count() > SHIELDED_TRANS_IN_BLOCK_COUNTS) {
            throw new BadBlockException(
                String.format("num: %d, shielded transaction count > %d",
                    block.getNum(), SHIELDED_TRANS_IN_BLOCK_COUNTS));
          }

          BlockCapsule newBlock;
          try {
            newBlock = this.khaosDb.push(block);
          } catch (UnLinkedBlockException e) {
            logger.error(
                    "LatestBlockHeaderHash: {}, latestBlockHeaderNumber: {}"
                            + ", latestSolidifiedBlockNum: {}.",
                    getDynamicPropertiesStore().getLatestBlockHeaderHash(),
                    getDynamicPropertiesStore().getLatestBlockHeaderNumber(),
                    getDynamicPropertiesStore().getLatestSolidifiedBlockNum());
            throw e;
          }

          // DB don't need lower block
          if (getDynamicPropertiesStore().getLatestBlockHeaderHash() == null) {
            if (newBlock.getNum() != 0) {
              return;
            }
          } else {
            if (newBlock.getNum() <= headerNumber) {
              return;
            }

            // switch fork
            if (!newBlock
                    .getParentHash()
                    .equals(getDynamicPropertiesStore().getLatestBlockHeaderHash())) {
              logger.warn("Switch fork! new head num = {}, block id = {}.",
                      newBlock.getNum(), newBlock.getBlockId());

              logger.warn(
                      "******** Before switchFork ******* push block: {}, new block: {}, "
                          + "dynamic head num: {}, dynamic head hash: {}, "
                          + "dynamic head timestamp: {}, khaosDb head: {}, "
                          + "khaosDb miniStore size: {}.",
                  block, newBlock,
                  chainBaseManager.getDynamicPropertiesStore().getLatestBlockHeaderNumber(),
                  chainBaseManager.getDynamicPropertiesStore().getLatestBlockHeaderHash(),
                  chainBaseManager.getDynamicPropertiesStore().getLatestBlockHeaderTimestamp(),
                  khaosDb.getHeadId(), khaosDb.getMiniStore().size());
              synchronized (forkLock) {
                switchFork(newBlock);
              }
              onBlockApplied(block);
              logger.info(SAVE_BLOCK, newBlock);

              logger.warn(
                  "******** After switchFork ******* push block: {}, new block: {}, "
                      + "dynamic head num: {}, dynamic head hash: {}, "
                      + "dynamic head timestamp: {}, khaosDb head: {}, "
                      + "khaosDb miniStore size: {}.",
                  block, newBlock,
                  chainBaseManager.getDynamicPropertiesStore().getLatestBlockHeaderNumber(),
                  chainBaseManager.getDynamicPropertiesStore().getLatestBlockHeaderHash(),
                  chainBaseManager.getDynamicPropertiesStore().getLatestBlockHeaderTimestamp(),
                  khaosDb.getHeadId(), khaosDb.getMiniStore().size());

              return;
            }
            long oldSolidNum = getDynamicPropertiesStore().getLatestSolidifiedBlockNum();
            long applyStartedNanos = System.nanoTime();
            long sessionOpenedNanos;
            long appliedNanos;
            long committedNanos;
            try (ISession tmpSession = revokingStore.buildSession()) {
              sessionOpenedNanos = System.nanoTime();
              applyBlock(newBlock, txs);
              appliedNanos = System.nanoTime();
              commitBlockSession(tmpSession, newBlock);
              committedNanos = System.nanoTime();
              khaosDb.getMiniStore().getByHash(newBlock.getBlockId()).commit(newBlock);
            } catch (Throwable throwable) {
              logger.error(throwable.getMessage(), throwable);
              khaosDb.removeBlk(block.getBlockId());
              clearSolidityContractTriggerCache(block.getNum());
              throw throwable;
            }
            long newSolidNum = getDynamicPropertiesStore().getLatestSolidifiedBlockNum();
            blockTrigger(newBlock, oldSolidNum, newSolidNum);
            long triggeredNanos = System.nanoTime();
            if (Boolean.getBoolean("tron.pathstate.attribution") && Metrics.enabled()) {
              BlockApplyMetrics.DURATION.labels("session_open")
                  .observe((sessionOpenedNanos - applyStartedNanos) / 1e9);
              BlockApplyMetrics.DURATION.labels("block_execute")
                  .observe((appliedNanos - sessionOpenedNanos) / 1e9);
            }
            logger.debug("PushBlock core stages: head={}, verifyMs={}, preApplyMs={}, applyMs={}, "
                    + "commitMs={}, triggerMs={}, throughTriggerMs={}, sessionOpenMs={}, "
                    + "blockExecuteMs={}", newBlock.getNum(),
                elapsedMillis(startedNanos, verifiedNanos),
                elapsedMillis(verifiedNanos, applyStartedNanos),
                elapsedMillis(applyStartedNanos, appliedNanos),
                elapsedMillis(appliedNanos, committedNanos),
                elapsedMillis(committedNanos, triggeredNanos),
                elapsedMillis(startedNanos, triggeredNanos),
                elapsedMillis(applyStartedNanos, sessionOpenedNanos),
                elapsedMillis(sessionOpenedNanos, appliedNanos));
          }
          onBlockApplied(block);
          logger.info(SAVE_BLOCK, newBlock);
        }
        //clear ownerAddressSet
        if (CollectionUtils.isNotEmpty(ownerAddressSet)) {
          Set<String> result = new HashSet<>();
          for (TransactionCapsule transactionCapsule : rePushTransactions) {
            filterOwnerAddress(transactionCapsule, result);
          }
          for (TransactionCapsule transactionCapsule : pushTransactionQueue) {
            filterOwnerAddress(transactionCapsule, result);
          }
          ownerAddressSet.clear();
          ownerAddressSet.addAll(result);
        }

        long cost = System.currentTimeMillis() - start;
        MetricsUtil.meterMark(MetricsKey.BLOCKCHAIN_BLOCK_PROCESS_TIME, cost);

        logger.info("PushBlock block number: {}, cost/txs: {}/{} {}.",
                block.getNum(), cost, block.getTransactions().size(), cost > 1000);

        Metrics.histogramObserve(timer);
      }
    } finally {
      setBlockWaitLock(false);
    }
  }

  private static long elapsedMillis(long startedNanos, long completedNanos) {
    return TimeUnit.NANOSECONDS.toMillis(completedNanos - startedNanos);
  }

  private void onBlockApplied(BlockCapsule block) {
    if (Metrics.enabled()) {
      Metrics.histogramObserve(MetricKeys.Histogram.BLOCK_TRANSACTION_COUNT,
          block.getTransactions().size(),
          StringUtil.encode58Check(block.getWitnessAddress().toByteArray()));
    }
  }

  void blockTrigger(final BlockCapsule block, long oldSolid, long newSolid) {
    // post block and logs for jsonrpc
    try {
      if (CommonParameter.getInstance().isJsonRpcHttpFullNodeEnable()) {
        postBlockFilter(block, false);
        postLogsFilter(block, false, false);
      }

      if (CommonParameter.getInstance().isJsonRpcHttpSolidityNodeEnable()) {
        postSolidityFilter(oldSolid, newSolid);
      }

      if (EventPluginLoader.getInstance().getVersion() != 0) {
        lastUsedSolidityNum = newSolid;
        return;
      }

      // if event subscribe is enabled, post block trigger to queue (real-time, not removed)
      postBlockTrigger(block, false);
      // if event subscribe is enabled, post solidity trigger to queue
      // (also emits solidified-mode block/transaction triggers)
      postSolidityTrigger(newSolid);
    } catch (Exception e) {
      logger.error("Block trigger failed. head: {}, oldSolid: {}, newSolid: {}",
          block.getNum(), oldSolid, newSolid, e);
      throw ExitManager.requestExit(new TronError(e, TronError.ErrCode.EVENT_SUBSCRIBE_ERROR));
    }
  }

  public void updateDynamicProperties(BlockCapsule block) {

    chainBaseManager.getDynamicPropertiesStore()
        .saveLatestBlockHeaderHash(block.getBlockId().getByteString());

    chainBaseManager.getDynamicPropertiesStore()
        .saveLatestBlockHeaderNumber(block.getNum());
    chainBaseManager.getDynamicPropertiesStore()
        .saveLatestBlockHeaderTimestamp(block.getTimeStamp());
    if (archiveFeaturesEnabled && Args.getInstance().isSolidityNode()) {
      // TrustNode supplies solid blocks. Capture this property before block finalization,
      // so RD, PathState and Common all include it and session rollback restores it.
      chainBaseManager.getDynamicPropertiesStore().saveLatestSolidifiedBlockNum(block.getNum());
    }
    long maxSize = chainBaseManager.getDynamicPropertiesStore().getLatestBlockHeaderNumber()
        - chainBaseManager.getDynamicPropertiesStore().getLatestSolidifiedBlockNum() + 1;
    // A solid height jump flushes several heights at once, so keep the layers above the auto-stop
    // height until the persisted height reaches it. A fork switch applies several blocks under one
    // stop check, so it also holds at that height. The next check can then see the exact height.
    long stopHeight = latestSolidityNumShutDown;
    if (stopHeight > 0) {
      long persisted = getDynamicPropertiesStore().getLatestBlockHeaderNumberFromDB();
      if (persisted < stopHeight || (persisted == stopHeight && block.isSwitch())) {
        maxSize = StrictMathWrapper.max(maxSize, block.getNum() - stopHeight);
      }
    }
    revokingStore.setMaxSize((int) maxSize);
    khaosDb.setMaxSize((int)
        (chainBaseManager.getDynamicPropertiesStore().getLatestBlockHeaderNumber()
            - chainBaseManager.getDynamicPropertiesStore().getLatestSolidifiedBlockNum()
            + 1));
    chainBaseManager.setLatestSaveBlockTime(System.currentTimeMillis());
    Metrics.gaugeSet(MetricKeys.Gauge.HEADER_HEIGHT, block.getNum());
    Metrics.gaugeSet(MetricKeys.Gauge.HEADER_TIME, block.getTimeStamp());
  }

  /**
   * Get the fork branch.
   */
  public LinkedList<BlockId> getBlockChainHashesOnFork(final BlockId forkBlockHash)
      throws NonCommonBlockException {
    final Pair<LinkedList<KhaosBlock>, LinkedList<KhaosBlock>> branch =
        this.khaosDb.getBranch(
            getDynamicPropertiesStore().getLatestBlockHeaderHash(), forkBlockHash);

    LinkedList<KhaosBlock> blockCapsules = branch.getValue();

    if (blockCapsules.isEmpty()) {
      logger.info("Empty branch {}.", forkBlockHash);
      return Lists.newLinkedList();
    }

    LinkedList<BlockId> result = blockCapsules.stream()
        .map(KhaosBlock::getId)
        .collect(Collectors.toCollection(LinkedList::new));

    result.add(new BlockId(blockCapsules.peekLast().getParentHash()));

    return result;
  }

  /**
   * Process transaction.
   */
  public TransactionInfo processTransaction(final TransactionCapsule trxCap, BlockCapsule blockCap)
      throws ValidateSignatureException, ContractValidateException, ContractExeException,
      AccountResourceInsufficientException, TransactionExpirationException,
      TooBigTransactionException, TooBigTransactionResultException,
      DupTransactionException, TaposException, ReceiptCheckErrException, VMIllegalException {
    if (trxCap == null) {
      return null;
    }
    Sha256Hash txId = trxCap.getTransactionId();
    int contractCount = trxCap.getInstance().getRawData().getContractCount();
    if (contractCount != 1) {
      throw new ContractSizeNotEqualToOneException(
          String.format("tx %s " + ActuatorConstant.CONTRACT_SIZE_NOT_EQUAL_TO_ONE,
              txId, contractCount));
    }
    Contract contract = trxCap.getInstance().getRawData().getContract(0);
    final Histogram.Timer requestTimer = Metrics.histogramStartTimer(
        MetricKeys.Histogram.PROCESS_TRANSACTION_LATENCY,
        Objects.nonNull(blockCap) ? MetricLabels.BLOCK : MetricLabels.TRX,
        contract.getType().name());

    long start = System.currentTimeMillis();

    if (Objects.nonNull(blockCap)) {
      chainBaseManager.getBalanceTraceStore().initCurrentTransactionBalanceTrace(trxCap);
      trxCap.setInBlock(true);
    }

    long detailStarted = ExecutionAttribution.start(ExecutionAttribution.Phase.VALIDATE);
    validateTapos(trxCap);
    validateCommon(trxCap);

    validateDup(trxCap);

    if (!trxCap.validateSignature(chainBaseManager.getAccountStore(),
        chainBaseManager.getDynamicPropertiesStore())) {
      throw new ValidateSignatureException(
          String.format(" %s transaction signature validate failed", txId));
    }

    if (!trxCap.isInBlock()) {
      trxCap.sanitize();
    }
    ExecutionAttribution.stage("validate", detailStarted);
    detailStarted = ExecutionAttribution.start(ExecutionAttribution.Phase.TRACE_INIT);
    TransactionTrace trace = new TransactionTrace(trxCap, StoreFactory.getInstance(),
        new RuntimeImpl());
    trxCap.setTrxTrace(trace);

    ExecutionAttribution.stage("trace_init", detailStarted);
    long feePartStarted = ExecutionAttribution.start(ExecutionAttribution.Phase.BANDWIDTH);
    consumeBandwidth(trxCap, trace);
    ExecutionAttribution.stage("bandwidth", feePartStarted);
    feePartStarted = ExecutionAttribution.start(ExecutionAttribution.Phase.MULTISIGN);
    consumeMultiSignFee(trxCap, trace);
    ExecutionAttribution.stage("multisign", feePartStarted);
    feePartStarted = ExecutionAttribution.start(ExecutionAttribution.Phase.MEMO);
    consumeMemoFee(trxCap, trace);
    ExecutionAttribution.stage("memo", feePartStarted);

    ExecutionAttribution.stage("fees", detailStarted);
    detailStarted = ExecutionAttribution.start(ExecutionAttribution.Phase.RUNTIME);
    trace.init(blockCap, eventPluginLoaded);
    trace.checkIsConstant();
    trace.exec();

    if (Objects.nonNull(blockCap)) {
      trace.setResult();
      if (trace.checkNeedRetry()) {
        trace.init(blockCap, eventPluginLoaded);
        trace.checkIsConstant();
        trace.exec();
        trace.setResult();
        logger.info("Retry result when push: {}, for tx id: {}, tx resultCode in receipt: {}.",
            blockCap.hasWitnessSignature(), txId, trace.getReceipt().getResult());
      }
      if (blockCap.hasWitnessSignature()) {
        trace.check();
      }
    }

    ExecutionAttribution.stage("runtime", detailStarted);
    detailStarted = ExecutionAttribution.start(ExecutionAttribution.Phase.FINALIZATION);
    trace.finalization();
    if (getDynamicPropertiesStore().supportVM()) {
      trxCap.setResult(trace.getTransactionContext());
    }
    ExecutionAttribution.stage("finalization", detailStarted);
    detailStarted = ExecutionAttribution.start(ExecutionAttribution.Phase.RESULT);
    chainBaseManager.getTransactionStore().put(trxCap.getTransactionId().getBytes(), trxCap);

    Optional.ofNullable(transactionCache)
        .ifPresent(t -> t.put(trxCap.getTransactionId().getBytes(),
            new BytesCapsule(ByteArray.fromLong(trxCap.getBlockNum()))));

    TransactionInfoCapsule transactionInfo = TransactionUtil
        .buildTransactionInfoInstance(trxCap, blockCap, trace);

    // if event subscribe is enabled, post contract triggers to queue
    // only trigger when process block
    if (Objects.nonNull(blockCap) && !blockCap.isMerkleRootEmpty()
        && EventPluginLoader.getInstance().getVersion() == 0) {
      String blockHash = blockCap.getBlockId().toString();
      postContractTrigger(trace, false, blockHash);
    }


    if (isMultiSignTransaction(trxCap.getInstance())) {
      ownerAddressSet.add(ByteArray.toHexString(trxCap.getOwnerAddress()));
    }

    if (Objects.nonNull(blockCap)) {
      chainBaseManager.getBalanceTraceStore()
          .updateCurrentTransactionStatus(
              trace.getRuntimeResult().getResultCode().name());
      chainBaseManager.getBalanceTraceStore().resetCurrentTransactionTrace();
    }
    //set the sort order
    trxCap.setOrder(transactionInfo.getFee());
    if (!eventPluginLoaded) {
      trxCap.setTrxTrace(null);
    }
    long cost = System.currentTimeMillis() - start;
    if (cost > 100) {
      String type = "broadcast";
      if (Objects.nonNull(blockCap)) {
        type = blockCap.hasWitnessSignature() ? "apply" : "pack";
      }
      logger.info("Process transaction {} cost {} ms during {}, {}",
             Hex.toHexString(transactionInfo.getId()), cost, type, contract.getType().name());
    }
    Metrics.histogramObserve(requestTimer);
    ExecutionAttribution.stage("result", detailStarted);
    ExecutionAttribution.phase(ExecutionAttribution.Phase.OTHER);
    return transactionInfo.getInstance();
  }

  /**
   * Generate a block.
   */
  public BlockCapsule generateBlock(Miner miner, long blockTime, long timeout) {
    String address =  StringUtil.encode58Check(miner.getWitnessAddress().toByteArray());
    final Histogram.Timer timer = Metrics.histogramStartTimer(
        MetricKeys.Histogram.BLOCK_GENERATE_LATENCY, address);
    Metrics.histogramObserve(MetricKeys.Histogram.MINER_DELAY,
        (System.currentTimeMillis() - blockTime) / Metrics.MILLISECONDS_PER_SECOND, address);
    long postponedTrxCount = 0;
    logger.info("Generate block {} begin.", chainBaseManager.getHeadBlockNum() + 1);

    BlockCapsule blockCapsule = new BlockCapsule(chainBaseManager.getHeadBlockNum() + 1,
        chainBaseManager.getHeadBlockId(),
        blockTime, miner.getWitnessAddress());
    blockCapsule.generatedByMyself = true;
    session.reset();
    session.setValue(revokingStore.buildSession());

    accountStateCallBack.preExecute(blockCapsule);

    if (getDynamicPropertiesStore().getAllowMultiSign() == 1) {
      byte[] privateKeyAddress = miner.getPrivateKeyAddress().toByteArray();
      AccountCapsule witnessAccount = getAccountStore()
          .get(miner.getWitnessAddress().toByteArray());
      if (!Arrays.equals(privateKeyAddress, witnessAccount.getWitnessPermissionAddress())) {
        logger.warn("Witness permission is wrong.");
        return null;
      }
    }

    HistoryBlockHashUtil.write(this, blockCapsule);

    Set<String> accountSet = new HashSet<>();
    AtomicInteger shieldedTransCounts = new AtomicInteger(0);
    List<TransactionCapsule> toBePacked = new ArrayList<>();
    long currentSize = blockCapsule.getInstance().getSerializedSize();
    boolean isSort = Args.getInstance().isOpenTransactionSort();
    int[] logSize = new int[] {pendingTransactions.size(), rePushTransactions.size(), 0, 0};
    while (pendingTransactions.size() > 0 || rePushTransactions.size() > 0) {
      boolean fromPending = false;
      TransactionCapsule trx;
      if (pendingTransactions.size() > 0) {
        trx = pendingTransactions.peek();
        if (isSort) {
          TransactionCapsule trxRepush = rePushTransactions.peek();
          if (trxRepush == null || trx.getOrder() >= trxRepush.getOrder()) {
            fromPending = true;
          } else {
            trx = rePushTransactions.poll();
            Metrics.gaugeInc(MetricKeys.Gauge.MANAGER_QUEUE, -1,
                MetricLabels.Gauge.QUEUE_REPUSH);
          }
        } else {
          fromPending = true;
        }
      } else {
        trx = rePushTransactions.poll();
        Metrics.gaugeInc(MetricKeys.Gauge.MANAGER_QUEUE, -1,
            MetricLabels.Gauge.QUEUE_REPUSH);
      }

      if (fromPending) {
        pendingTransactions.poll();
        Metrics.gaugeInc(MetricKeys.Gauge.MANAGER_QUEUE, -1,
                MetricLabels.Gauge.QUEUE_PENDING);
      }

      if (trx == null) {
        //  transaction may be removed by rePushLoop.
        logger.warn("Trx is null, fromPending: {}, pending: {}, repush: {}.",
                fromPending, pendingTransactions.size(), rePushTransactions.size());
        continue;
      }
      if (System.currentTimeMillis() > timeout) {
        logger.warn("Processing transaction time exceeds the producing time {}.",
            System.currentTimeMillis());
        break;
      }

      // check the block size
      long trxPackSize = trx.computeTrxSizeForBlockMessage();
      if ((currentSize + trxPackSize)
          > ChainConstant.BLOCK_SIZE) {
        postponedTrxCount++;
        continue; // try pack more small trx
      }
      //shielded transaction
      Transaction transaction = trx.getInstance();
      if (isShieldedTransaction(transaction)
          && shieldedTransCounts.incrementAndGet() > SHIELDED_TRANS_IN_BLOCK_COUNTS) {
        continue;
      }
      //multi sign transaction
      byte[] owner = trx.getOwnerAddress();
      String ownerAddress = ByteArray.toHexString(owner);
      if (accountSet.contains(ownerAddress)) {
        continue;
      } else {
        if (isMultiSignTransaction(transaction)) {
          accountSet.add(ownerAddress);
        }
      }

      if (isExchangeTransaction(transaction)) {
        continue;
      }

      if (ownerAddressSet.contains(ownerAddress)) {
        trx.setVerified(false);
      }
      // apply transaction
      try (ISession tmpSession = revokingStore.buildSession()) {
        accountStateCallBack.preExeTrans();
        processTransaction(trx, blockCapsule);
        accountStateCallBack.exeTransFinish();
        tmpSession.merge();
        toBePacked.add(trx);
        currentSize += trxPackSize;
        if (fromPending) {
          logSize[2] += 1;
        } else {
          logSize[3] += 1;
        }
      } catch (Exception e) {
        logger.warn("Process trx {} failed when generating block {}, {}.", trx.getTransactionId(),
            blockCapsule.getNum(), e.getMessage());
      }
    }
    blockCapsule.addAllTransactions(toBePacked);
    accountStateCallBack.executeGenerateFinish();

    blockCapsule.setMerkleRoot();
    session.reset();

    blockCapsule.sign(miner.getPrivateKey());

    BlockCapsule capsule = new BlockCapsule(blockCapsule.getInstance());
    capsule.generatedByMyself = true;
    Metrics.histogramObserve(timer);
    logger.info("Generate block {} success, trxs:{}, before pendingCount: {}, rePushCount: {}, "
            + "from pending: {}, rePush: {}, after pendingCount: {}, rePushCount: {}, "
            + "postponedCount: {}, blockSize: {} B",
        capsule.getNum(), capsule.getTransactions().size(),
        logSize[0], logSize[1], logSize[2], logSize[3],
        pendingTransactions.size(), rePushTransactions.size(), postponedTrxCount,
        capsule.getSerializedSize());

    return capsule;
  }

  private void filterOwnerAddress(TransactionCapsule transactionCapsule, Set<String> result) {
    byte[] owner = transactionCapsule.getOwnerAddress();
    String ownerAddress = ByteArray.toHexString(owner);
    if (ownerAddressSet.contains(ownerAddress)) {
      result.add(ownerAddress);
    }
  }

  private boolean isMultiSignTransaction(Transaction transaction) {
    Contract contract = transaction.getRawData().getContract(0);
    switch (contract.getType()) {
      case AccountPermissionUpdateContract:
      case WitnessCreateContract: {
        return true;
      }
      default:
    }
    return false;
  }

  private boolean isShieldedTransaction(Transaction transaction) {
    Contract contract = transaction.getRawData().getContract(0);
    switch (contract.getType()) {
      case ShieldedTransferContract: {
        return true;
      }
      default:
        return false;
    }
  }

  private boolean isExchangeTransaction(Transaction transaction) {
    if (getDynamicPropertiesStore().allowHardenExchangeCalculation()) {
      return false;
    }
    Contract contract = transaction.getRawData().getContract(0);
    switch (contract.getType()) {
      case ExchangeTransactionContract: {
        return true;
      }
      default:
        return false;
    }
  }

  private void rejectExchangeTransaction(Transaction transaction) throws ContractValidateException {
    if (isExchangeTransaction(transaction) && chainBaseManager.getForkController()
            .pass(Parameter.ForkBlockVersionEnum.VERSION_4_8_0_1)) {
      throw new ContractValidateException("ExchangeTransactionContract is rejected");
    }
  }

  public TransactionStore getTransactionStore() {
    return chainBaseManager.getTransactionStore();
  }

  public TransactionHistoryStore getTransactionHistoryStore() {
    return chainBaseManager.getTransactionHistoryStore();
  }

  public TransactionRetStore getTransactionRetStore() {
    return chainBaseManager.getTransactionRetStore();
  }

  public BlockStore getBlockStore() {
    return chainBaseManager.getBlockStore();
  }

  /**
   * process block.
   */
  private void processBlock(BlockCapsule block, List<TransactionCapsule> txs)
      throws ValidateSignatureException, ContractValidateException, ContractExeException,
      AccountResourceInsufficientException, TaposException, TooBigTransactionException,
      DupTransactionException, TransactionExpirationException, ValidateScheduleException,
      ReceiptCheckErrException, VMIllegalException, TooBigTransactionResultException,
      ZksnarkException, BadBlockException, EventBloomException {
    long startedNanos = System.nanoTime();
    // todo set revoking db max size.

    // checkWitness
    if (!consensus.validBlock(block)) {
      throw new ValidateScheduleException("validateWitnessSchedule error");
    }

    chainBaseManager.getBalanceTraceStore().initCurrentBlockBalanceTrace(block);

    //reset BlockEnergyUsage
    chainBaseManager.getDynamicPropertiesStore().saveBlockEnergyUsage(0);
    //parallel check sign
    if (!block.generatedByMyself) {
      try {
        preValidateTransactionSign(txs);
      } catch (InterruptedException e) {
        logger.error("Parallel check sign interrupted exception! block info: {}.", block, e);
        Thread.currentThread().interrupt();
      }
    }

    TransactionRetCapsule transactionRetCapsule =
        new TransactionRetCapsule(block);
    HistoryBlockHashUtil.write(this, block);
    long transactionStartedNanos = System.nanoTime();
    try (ExecutionAttribution detail = ExecutionAttribution.open(
        block.getNum(), block.getBlockId().toString())) {
      long loopStarted = ExecutionAttribution.start();
      merkleContainer.resetCurrentMerkleTree();
      ExecutionAttribution.phase(ExecutionAttribution.Phase.CALLBACK);
      accountStateCallBack.preExecute(block);
      ExecutionAttribution.phase(ExecutionAttribution.Phase.OTHER);
      List<TransactionInfo> results = new ArrayList<>();
      long num = block.getNum();
      for (TransactionCapsule transactionCapsule : block.getTransactions()) {
        rejectExchangeTransaction(transactionCapsule.getInstance());
        if (chainBaseManager.getDynamicPropertiesStore().allowConsensusLogicOptimization()
            && transactionCapsule.retCountIsGreatThanContractCount()) {
          throw new BadBlockException(String.format("The result count %d of this transaction %s is "
                  + "greater than its contract count %d", transactionCapsule.getRetCount(),
              transactionCapsule.getTransactionId(), transactionCapsule.getContractCount()));
        }
        transactionCapsule.setBlockNum(num);
        if (block.generatedByMyself) {
          transactionCapsule.setVerified(true);
        }
        long callbackStarted = ExecutionAttribution.start(ExecutionAttribution.Phase.CALLBACK);
        accountStateCallBack.preExeTrans();
        ExecutionAttribution.stage("callback", callbackStarted);
        ExecutionAttribution.phase(ExecutionAttribution.Phase.OTHER);
        TransactionInfo result = processTransaction(transactionCapsule, block);
        callbackStarted = ExecutionAttribution.start(ExecutionAttribution.Phase.CALLBACK);
        accountStateCallBack.exeTransFinish();
        ExecutionAttribution.stage("callback", callbackStarted);
        ExecutionAttribution.phase(ExecutionAttribution.Phase.OTHER);
        if (Objects.nonNull(result)) {
          results.add(result);
        }
      }
      transactionRetCapsule.addAllTransactionInfos(results);
      long finishStarted = ExecutionAttribution.start(ExecutionAttribution.Phase.CALLBACK);
      accountStateCallBack.executePushFinish();
      ExecutionAttribution.stage("callback", finishStarted);
      ExecutionAttribution.stage("loop", loopStarted);
      if (detail != null) {
        detail.publish();
      }
    } finally {
      accountStateCallBack.exceptionFinish();
    }
    long transactionCompletedNanos = System.nanoTime();
    merkleContainer.saveCurrentMerkleTreeAsBestMerkleTree(block.getNum());
    block.setResult(transactionRetCapsule);
    if (getDynamicPropertiesStore().getAllowAdaptiveEnergy() == 1) {
      EnergyProcessor energyProcessor = new EnergyProcessor(
          chainBaseManager.getDynamicPropertiesStore(), chainBaseManager.getAccountStore());
      energyProcessor.updateTotalEnergyAverageUsage();
      energyProcessor.updateAdaptiveTotalEnergyLimit();
    }

    payReward(block);

    boolean flag = chainBaseManager.getDynamicPropertiesStore().getNextMaintenanceTime()
        <= block.getTimeStamp();
    if (flag) {
      boolean strictEcdsaValidation = getDynamicPropertiesStore()
          .allowStrictEcdsaValidation();
      proposalController.processProposals();
      if (!strictEcdsaValidation && getDynamicPropertiesStore()
          .allowStrictEcdsaValidation()) {
        // Legacy verification results must not survive the consensus-rule activation boundary.
        invalidateTransactionVerificationCache();
      }
    }

    if (!consensus.applyBlock(block)) {
      throw new BadBlockException("consensus apply block failed");
    }

    if (flag) {
      chainBaseManager.getForkController().reset();
    }

    updateTransHashCache(block);
    updateRecentBlock(block);
    updateRecentTransaction(block);
    updateDynamicProperties(block);

    chainBaseManager.getBalanceTraceStore().resetCurrentBlockTrace();

    Bloom blockBloom = chainBaseManager.getSectionBloomStore()
        .initBlockSection(transactionRetCapsule);
    chainBaseManager.getSectionBloomStore().write(block.getNum());
    block.setBloom(blockBloom);
    long completedNanos = System.nanoTime();
    logger.debug("ProcessBlock stages: head={}, preTxMs={}, txLoopMs={}, postTxMs={}, totalMs={}",
        block.getNum(), elapsedMillis(startedNanos, transactionStartedNanos),
        elapsedMillis(transactionStartedNanos, transactionCompletedNanos),
        elapsedMillis(transactionCompletedNanos, completedNanos),
        elapsedMillis(startedNanos, completedNanos));
  }

  private void invalidateTransactionVerificationCache() {
    pendingTransactions.forEach(tx -> tx.setVerified(false));
    rePushTransactions.forEach(tx -> tx.setVerified(false));
    poppedTransactions.forEach(tx -> tx.setVerified(false));
    pushTransactionQueue.forEach(tx -> tx.setVerified(false));
  }

  private void payReward(BlockCapsule block) {
    WitnessCapsule witnessCapsule =
        chainBaseManager.getWitnessStore().getUnchecked(block.getInstance().getBlockHeader()
            .getRawData().getWitnessAddress().toByteArray());
    if (getDynamicPropertiesStore().allowChangeDelegation()) {
      mortgageService.payBlockReward(witnessCapsule.getAddress().toByteArray(),
          getDynamicPropertiesStore().getWitnessPayPerBlock());
      mortgageService.payStandbyWitness();

      if (chainBaseManager.getDynamicPropertiesStore().supportTransactionFeePool()) {
        long transactionFeeReward = floorDiv(
            chainBaseManager.getDynamicPropertiesStore().getTransactionFeePool(),
                Constant.TRANSACTION_FEE_POOL_PERIOD,
            chainBaseManager.getDynamicPropertiesStore().disableJavaLangMath());
        mortgageService.payTransactionFeeReward(witnessCapsule.getAddress().toByteArray(),
            transactionFeeReward);
        chainBaseManager.getDynamicPropertiesStore().saveTransactionFeePool(
            chainBaseManager.getDynamicPropertiesStore().getTransactionFeePool()
                - transactionFeeReward);
      }
    } else {
      byte[] witness = block.getWitnessAddress().toByteArray();
      AccountCapsule account = getAccountStore().get(witness);
      account.setAllowance(account.getAllowance()
          + chainBaseManager.getDynamicPropertiesStore().getWitnessPayPerBlock());

      if (chainBaseManager.getDynamicPropertiesStore().supportTransactionFeePool()) {
        long transactionFeeReward = floorDiv(
            chainBaseManager.getDynamicPropertiesStore().getTransactionFeePool(),
                Constant.TRANSACTION_FEE_POOL_PERIOD,
            chainBaseManager.getDynamicPropertiesStore().disableJavaLangMath());
        account.setAllowance(account.getAllowance() + transactionFeeReward);
        chainBaseManager.getDynamicPropertiesStore().saveTransactionFeePool(
            chainBaseManager.getDynamicPropertiesStore().getTransactionFeePool()
                - transactionFeeReward);
      }

      getAccountStore().put(account.createDbKey(), account);
    }
  }

  private void postSolidityLogContractTrigger(Long blockNum, Long lastSolidityNum) {
    if (blockNum > lastSolidityNum) {
      return;
    }
    BlockingQueue contractLogTriggersQueue = Args.getSolidityContractLogTriggerMap()
        .get(blockNum);
    while (!contractLogTriggersQueue.isEmpty()) {
      ContractLogTrigger triggerCapsule = (ContractLogTrigger) contractLogTriggersQueue.poll();
      if (triggerCapsule == null) {
        break;
      }
      if (containsTransaction(ByteArray.fromHexString(triggerCapsule
          .getTransactionId()))) {
        triggerCapsule.setTriggerName(Trigger.SOLIDITYLOG_TRIGGER_NAME);
        EventPluginLoader.getInstance().postSolidityLogTrigger(triggerCapsule);
      } else {
        // when switch fork, block will be post to triggerCapsuleQueue, transaction may be not found
        logger.error("PostSolidityLogContractTrigger txId = {} not contains transaction.",
            triggerCapsule.getTransactionId());
      }
    }
    Args.getSolidityContractLogTriggerMap().remove(blockNum);
  }

  private void postSolidityEventContractTrigger(Long blockNum, Long lastSolidityNum) {
    if (blockNum > lastSolidityNum) {
      return;
    }
    BlockingQueue contractEventTriggersQueue = Args.getSolidityContractEventTriggerMap()
        .get(blockNum);
    while (!contractEventTriggersQueue.isEmpty()) {
      ContractEventTrigger triggerCapsule = (ContractEventTrigger) contractEventTriggersQueue
          .poll();
      if (triggerCapsule == null) {
        break;
      }
      if (containsTransaction(ByteArray.fromHexString(triggerCapsule
          .getTransactionId()))) {
        triggerCapsule.setTriggerName(Trigger.SOLIDITYEVENT_TRIGGER_NAME);
        EventPluginLoader.getInstance().postSolidityEventTrigger(triggerCapsule);
      }
    }
    Args.getSolidityContractEventTriggerMap().remove(blockNum);
  }

  private void updateTransHashCache(BlockCapsule block) {
    for (TransactionCapsule transactionCapsule : block.getTransactions()) {
      this.transactionIdCache.put(transactionCapsule.getTransactionId(), true);
    }
  }

  public void updateRecentBlock(BlockCapsule block) {
    chainBaseManager.getRecentBlockStore().put(ByteArray.subArray(
        ByteArray.fromLong(block.getNum()), 6, 8),
        new BytesCapsule(ByteArray.subArray(block.getBlockId().getBytes(), 8, 16)));
  }

  public void updateRecentTransaction(BlockCapsule block) {
    List list = new ArrayList<>();
    block.getTransactions().forEach(capsule -> {
      list.add(capsule.getTransactionId().toString());
    });
    RecentTransactionItem item = new RecentTransactionItem(block.getNum(), list);
    chainBaseManager.getRecentTransactionStore().put(
            ByteArray.subArray(ByteArray.fromLong(block.getNum()), 6, 8),
            new BytesCapsule(JsonUtil.obj2Json(item).getBytes()));
  }

  public void updateFork(BlockCapsule block) {
    int blockVersion = block.getInstance().getBlockHeader().getRawData().getVersion();
    if (blockVersion > ChainConstant.BLOCK_VERSION) {
      logger.warn("Newer block version found: {}, YOU MUST UPGRADE java-tron!", blockVersion);
    }
    chainBaseManager.getForkController().update(block);
  }

  public long getSyncBeginNumber() {
    logger.info("HeadNumber: {}, syncBeginNumber: {}, solidBlockNumber: {}.",
        chainBaseManager.getDynamicPropertiesStore().getLatestBlockHeaderNumber(),
        chainBaseManager.getDynamicPropertiesStore().getLatestBlockHeaderNumber()
            - revokingStore.size(),
        chainBaseManager.getDynamicPropertiesStore().getLatestSolidifiedBlockNum());
    return this.fetchSyncBeginNumber();
  }

  public long fetchSyncBeginNumber() {
    return chainBaseManager.getDynamicPropertiesStore().getLatestBlockHeaderNumber()
        - revokingStore.size();
  }

  public AssetIssueStore getAssetIssueStore() {
    return chainBaseManager.getAssetIssueStore();
  }


  public AssetIssueV2Store getAssetIssueV2Store() {
    return chainBaseManager.getAssetIssueV2Store();
  }

  public AccountIdIndexStore getAccountIdIndexStore() {
    return chainBaseManager.getAccountIdIndexStore();
  }

  public NullifierStore getNullifierStore() {
    return chainBaseManager.getNullifierStore();
  }

  public int getCachedTransactionSize() {
    return pushTransactionQueue.size() + getPendingTransactions().size()
        + getRePushTransactions().size();
  }

  public boolean isTooManyPending() {
    return getCachedTransactionSize() > maxTransactionPendingSize;
  }

  private void preValidateTransactionSign(List<TransactionCapsule> txs)
      throws InterruptedException, ValidateSignatureException {
    int transSize = txs.size();
    if (transSize <= 0) {
      return;
    }
    Histogram.Timer requestTimer = Metrics.histogramStartTimer(
        MetricKeys.Histogram.VERIFY_SIGN_LATENCY, MetricLabels.TRX);
    try {
      validateTransactionSignatureLengths(txs);
      CountDownLatch countDownLatch = new CountDownLatch(transSize);
      List<Future<Boolean>> futures = new ArrayList<>(transSize);

      for (TransactionCapsule transaction : txs) {
        Future<Boolean> future = validateSignService
            .submit(new ValidateSignTask(transaction, countDownLatch, chainBaseManager));
        futures.add(future);
      }
      countDownLatch.await();

      for (Future<Boolean> future : futures) {
        try {
          future.get();
        } catch (ExecutionException e) {
          throw new ValidateSignatureException(e.getCause().getMessage());
        }
      }
    } finally {
      Metrics.histogramObserve(requestTimer);
    }
  }

  private void validateTransactionSignatureLengths(List<TransactionCapsule> txs)
      throws ValidateSignatureException {
    boolean strictEcdsaValidation = chainBaseManager.getDynamicPropertiesStore()
        .allowStrictEcdsaValidation();
    for (TransactionCapsule transaction : txs) {
      for (ByteString signature : transaction.getInstance().getSignatureList()) {
        if (signature.size() < Constant.PER_SIGN_LENGTH
            || (strictEcdsaValidation && !SignUtils.isValidLength(signature.size()))) {
          throw new ValidateSignatureException("Signature size is " + signature.size());
        }
      }
    }
  }

  public void rePush(TransactionCapsule tx) {
    if (containsTransaction(tx)) {
      return;
    }

    String ownerAddress = ByteArray.toHexString(tx.getOwnerAddress());
    synchronized (this) {
      if (ownerAddressSet.contains(ownerAddress)) {
        tx.setVerified(false);
      }
    }

    try {
      this.pushTransaction(tx);
    } catch (ValidateSignatureException | ContractValidateException | ContractExeException
        | AccountResourceInsufficientException | VMIllegalException e) {
      logger.debug(e.getMessage(), e);
    } catch (DupTransactionException e) {
      logger.debug("Pending manager: dup trans", e);
    } catch (TaposException e) {
      logger.debug("Pending manager: tapos exception", e);
    } catch (TooBigTransactionException e) {
      logger.debug("Pending manager: too big transaction", e);
    } catch (TransactionExpirationException e) {
      logger.debug("Pending manager: expiration transaction", e);
    } catch (ReceiptCheckErrException e) {
      logger.debug("Pending manager: outOfSlotTime transaction", e);
    } catch (TooBigTransactionResultException e) {
      logger.debug("Pending manager: too big transaction result", e);
    }
  }

  public long getHeadBlockNum() {
    return getDynamicPropertiesStore().getLatestBlockHeaderNumber();
  }

  public void setCursor(Chainbase.Cursor cursor) {
    if (cursor == Chainbase.Cursor.PBFT) {
      long headNum = getHeadBlockNum();
      long pbftNum = chainBaseManager.getCommonDataBase().getLatestPbftBlockNum();
      revokingStore.setCursor(cursor, headNum - pbftNum);
    } else {
      revokingStore.setCursor(cursor);
    }
  }

  public void resetCursor() {
    revokingStore.setCursor(Chainbase.Cursor.HEAD, 0L);
  }

  private void startEventSubscribing() {

    try {
      eventPluginLoaded = EventPluginLoader.getInstance()
          .start(Args.getInstance().getEventPluginConfig());

      if (!eventPluginLoaded) {
        throw new EventException("Failed to load eventPlugin.");
      }

      FilterQuery eventFilter = Args.getInstance().getEventFilter();
      if (!Objects.isNull(eventFilter)) {
        EventPluginLoader.getInstance().setFilterQuery(eventFilter);
      }

    } catch (Exception e) {
      throw new TronError(e, TronError.ErrCode.EVENT_SUBSCRIBE_INIT);
    }
  }

  private void postSolidityFilter(final long oldSolidNum, final long latestSolidifiedBlockNumber) {
    if (oldSolidNum >= latestSolidifiedBlockNumber) {
      return;
    }

    List<BlockCapsule> capsuleList = getContinuousBlockCapsule(latestSolidifiedBlockNumber);
    for (BlockCapsule blockCapsule : capsuleList) {
      postBlockFilter(blockCapsule, true);
      postLogsFilter(blockCapsule, true, false);
    }
  }

  private void postSolidityTrigger(final long latestSolidifiedBlockNumber) {
    // solidified-mode block trigger: emit the newly-solidified blocks (never removed,
    // since solidified blocks cannot be reorged).
    if (eventPluginLoaded && EventPluginLoader.getInstance().isBlockLogTriggerEnable()
        && EventPluginLoader.getInstance().isBlockLogTriggerSolidified()) {
      for (BlockCapsule capsule : getContinuousBlockCapsule(latestSolidifiedBlockNumber)) {
        BlockLogTriggerCapsule blockLogTriggerCapsule = new BlockLogTriggerCapsule(capsule);
        blockLogTriggerCapsule.setLatestSolidifiedBlockNumber(latestSolidifiedBlockNumber);
        if (!triggerCapsuleQueue.offer(blockLogTriggerCapsule)) {
          logger.info("Too many triggers, block trigger lost: {}.", capsule.getBlockId());
        }
      }
    }

    // solidified-mode transaction trigger: emit transactions of the newly-solidified blocks.
    if (eventPluginLoaded && EventPluginLoader.getInstance().isTransactionLogTriggerEnable()
        && EventPluginLoader.getInstance().isTransactionLogTriggerSolidified()) {
      for (BlockCapsule capsule : getContinuousBlockCapsule(latestSolidifiedBlockNumber)) {
        processTransactionTrigger(capsule, false);
      }
    }

    if (eventPluginLoaded && EventPluginLoader.getInstance().isSolidityLogTriggerEnable()) {
      for (Long i : Args.getSolidityContractLogTriggerMap().keySet()) {
        postSolidityLogContractTrigger(i, latestSolidifiedBlockNumber);
      }
    }

    if (eventPluginLoaded && EventPluginLoader.getInstance().isSolidityEventTriggerEnable()) {
      for (Long i : Args.getSolidityContractEventTriggerMap().keySet()) {
        postSolidityEventContractTrigger(i, latestSolidifiedBlockNumber);
      }
    }

    if (eventPluginLoaded && EventPluginLoader.getInstance().isSolidityTriggerEnable()) {
      List<BlockCapsule> capsuleList = getContinuousBlockCapsule(latestSolidifiedBlockNumber);
      for (BlockCapsule blockCapsule : capsuleList) {
        SolidityTriggerCapsule solidityTriggerCapsule
            = new SolidityTriggerCapsule(blockCapsule.getNum());//unique key
        solidityTriggerCapsule.setTimeStamp(blockCapsule.getTimeStamp());
        boolean result = triggerCapsuleQueue.offer(solidityTriggerCapsule);
        if (!result) {
          logger.info("Too many trigger, lost solidified trigger, block number: {}.",
              blockCapsule.getNum());
        }
      }
    }
    lastUsedSolidityNum = latestSolidifiedBlockNumber;
  }

  private void processTransactionTrigger(BlockCapsule newBlock, boolean removed) {
    List<TransactionCapsule> transactionCapsuleList = newBlock.getTransactions();

    // need to set eth compatible data from transactionInfoList
    if (EventPluginLoader.getInstance().isTransactionLogTriggerEthCompatible()
          && newBlock.getNum() != 0) {
      TransactionInfoList transactionInfoList = getTransactionInfoByBlockNum(newBlock.getNum());
      if (transactionCapsuleList.size() == transactionInfoList.getTransactionInfoCount()) {
        long cumulativeEnergyUsed = 0;
        long cumulativeLogCount = 0;
        long energyUnitPrice = chainBaseManager.getDynamicPropertiesStore().getEnergyFee();

        for (int i = 0; i < transactionCapsuleList.size(); i++) {
          TransactionInfo transactionInfo = transactionInfoList.getTransactionInfo(i);
          TransactionCapsule transactionCapsule = transactionCapsuleList.get(i);
          // reset block num to ignore value is -1
          transactionCapsule.setBlockNum(newBlock.getNum());

          cumulativeEnergyUsed += postTransactionTrigger(transactionCapsule, newBlock, i,
              cumulativeEnergyUsed, cumulativeLogCount, transactionInfo, energyUnitPrice, removed);

          cumulativeLogCount += transactionInfo.getLogCount();
        }
      } else {
        logger.error("PostBlockTrigger blockNum = {} has no transactions or {}.",
            newBlock.getNum(),
            "the sizes of transactionInfoList and transactionCapsuleList are not equal");
        for (TransactionCapsule e : newBlock.getTransactions()) {
          postTransactionTrigger(e, newBlock, removed);
        }
      }
    } else {
      for (TransactionCapsule e : newBlock.getTransactions()) {
        postTransactionTrigger(e, newBlock, removed);
      }
    }
  }

  private void reOrgLogsFilter() {
    if (CommonParameter.getInstance().isJsonRpcHttpFullNodeEnable()) {
      logger.info("Switch fork occurred, post reOrgLogsFilter.");

      try {
        BlockCapsule oldHeadBlock = chainBaseManager.getBlockById(
            getDynamicPropertiesStore().getLatestBlockHeaderHash());
        postLogsFilter(oldHeadBlock, false, true);
      } catch (BadItemException | ItemNotFoundException e) {
        logger.error("Block header hash does not exist or is bad: {}.",
            getDynamicPropertiesStore().getLatestBlockHeaderHash());
      }
    }
  }

  // Post the FULL-stream block and logs filters for each block of the new canonical branch
  // (oldest-first). Must be kept in sync with the FULL-filter section of blockTrigger.
  // Solidity filters are intentionally not posted here: solidification events for these
  // blocks arrive later, when postSolidityFilter runs against the then-canonical chain.
  // Re-emit the per-block subscription events for a newly-applied fork branch after a chain
  // reorg: JSON-RPC block/logs filters and event-subscribe block/transaction triggers. The
  // fork-switch path returns before blockTrigger() runs, so without this these forward events
  // would be lost for the re-applied blocks (contract triggers are already re-emitted during
  // applyBlock). All emitted as forward (removed=false): these blocks are now canonical.
  private void reApplyBlockEvents(List<KhaosBlock> newBranch) {
    if (CommonParameter.getInstance().isJsonRpcHttpFullNodeEnable()) {
      for (KhaosBlock khaosBlock : newBranch) {
        BlockCapsule blockCapsule = khaosBlock.getBlk();
        postBlockFilter(blockCapsule, false);
        postLogsFilter(blockCapsule, false, false);
      }
    }

    if (EventPluginLoader.getInstance().getVersion() == 0) {
      for (KhaosBlock khaosBlock : newBranch) {
        postBlockTrigger(khaosBlock.getBlk(), false);
      }
    }
  }

  private void postBlockFilter(final BlockCapsule blockCapsule, boolean solidified) {
    BlockFilterCapsule blockFilterCapsule =
        new BlockFilterCapsule(blockCapsule, solidified);
    filterCapsuleQueue.offer(blockFilterCapsule);
  }

  private void postLogsFilter(final BlockCapsule blockCapsule, boolean solidified,
      boolean removed) {
    if (!blockCapsule.getTransactions().isEmpty()) {
      long blockNumber = blockCapsule.getNum();
      List<TransactionInfo> transactionInfoList
              = getTransactionInfoByBlockNum(blockNumber).getTransactionInfoList();
      LogsFilterCapsule logsFilterCapsule = new LogsFilterCapsule(blockNumber,
          blockCapsule.getBlockId().toString(), blockCapsule.getBloom(), transactionInfoList,
          solidified, removed);

      filterCapsuleQueue.offer(logsFilterCapsule);
    }
  }

  // Real-time block/transaction triggers for a single block. The solidified-mode batch is
  // handled in postSolidityTrigger (driven by solidification advancement), so here we only
  // emit for triggers configured as non-solidified. {@code removed=true} re-emits the same
  // trigger when the block is rolled back by a chain reorg (see reOrgBlockTrigger).
  void postBlockTrigger(final BlockCapsule blockCapsule, boolean removed) {
    long solidityBlkNum = getDynamicPropertiesStore().getLatestSolidifiedBlockNum();

    if (eventPluginLoaded && EventPluginLoader.getInstance().isBlockLogTriggerEnable()
        && !EventPluginLoader.getInstance().isBlockLogTriggerSolidified()) {
      BlockLogTriggerCapsule blockLogTriggerCapsule = new BlockLogTriggerCapsule(blockCapsule);
      blockLogTriggerCapsule.setLatestSolidifiedBlockNumber(solidityBlkNum);
      blockLogTriggerCapsule.setRemoved(removed);
      if (!triggerCapsuleQueue.offer(blockLogTriggerCapsule)) {
        logger.info("Too many triggers, block trigger lost: {}.", blockCapsule.getBlockId());
      }
    }

    if (eventPluginLoaded && EventPluginLoader.getInstance().isTransactionLogTriggerEnable()
        && !EventPluginLoader.getInstance().isTransactionLogTriggerSolidified()) {
      processTransactionTrigger(blockCapsule, removed);
    }
  }

  private List<BlockCapsule> getContinuousBlockCapsule(long solidityBlkNum) {
    List<BlockCapsule> capsuleList = new ArrayList<>();
    long start = lastUsedSolidityNum < 0 ? solidityBlkNum : (lastUsedSolidityNum + 1);
    if (solidityBlkNum > start) {
      logger.info("Continuous block start:{}, end:{}", start, solidityBlkNum);
    }
    for (long blockNum = start; blockNum <= solidityBlkNum; blockNum++) {
      try {
        BlockCapsule capsule = chainBaseManager.getBlockByNum(blockNum);
        capsuleList.add(capsule);
      } catch (Exception e) {
        logger.error("GetContinuousBlockCapsule getBlockByNum blkNum = {} except, error is {}.",
            solidityBlkNum, e.getMessage());
      }
    }
    return capsuleList;
  }

  // return energyUsageTotal of the current transaction
  // cumulativeEnergyUsed is the total of energy used before the current transaction
  private long postTransactionTrigger(final TransactionCapsule trxCap,
      final BlockCapsule blockCap, int index, long preCumulativeEnergyUsed,
      long cumulativeLogCount, final TransactionInfo transactionInfo, long energyUnitPrice,
      boolean removed) {
    TransactionLogTriggerCapsule trx = new TransactionLogTriggerCapsule(trxCap, blockCap,
        index, preCumulativeEnergyUsed, cumulativeLogCount, transactionInfo, energyUnitPrice);
    trx.setLatestSolidifiedBlockNumber(getDynamicPropertiesStore()
        .getLatestSolidifiedBlockNum());
    trx.setRemoved(removed);
    if (!triggerCapsuleQueue.offer(trx)) {
      logger.info("Too many triggers, transaction trigger lost: {}.", trxCap.getTransactionId());
    }

    return trx.getTransactionLogTrigger().getEnergyUsageTotal();
  }


  private void postTransactionTrigger(final TransactionCapsule trxCap,
      final BlockCapsule blockCap, boolean removed) {
    TransactionLogTriggerCapsule trx = new TransactionLogTriggerCapsule(trxCap, blockCap);
    trx.setLatestSolidifiedBlockNumber(getDynamicPropertiesStore()
        .getLatestSolidifiedBlockNum());
    trx.setRemoved(removed);
    if (!triggerCapsuleQueue.offer(trx)) {
      logger.info("Too many triggers, transaction trigger lost: {}.", trxCap.getTransactionId());
    }
  }

  private void reOrgContractTrigger() {
    if (eventPluginLoaded
        && (EventPluginLoader.getInstance().isContractEventTriggerEnable()
        || EventPluginLoader.getInstance().isContractLogTriggerEnable())) {
      logger.info("Switch fork occurred, post reOrgContractTrigger.");
      try {
        BlockCapsule oldHeadBlock = chainBaseManager.getBlockById(
            getDynamicPropertiesStore().getLatestBlockHeaderHash());
        for (TransactionCapsule trx : oldHeadBlock.getTransactions()) {
          postContractTrigger(trx.getTrxTrace(), true, oldHeadBlock.getBlockId().toString());
        }
      } catch (BadItemException | ItemNotFoundException e) {
        logger.error("Block header hash does not exist or is bad: {}.",
            getDynamicPropertiesStore().getLatestBlockHeaderHash());
      }
    }
    clearSolidityContractTriggerCache(getHeadBlockNum());
  }

  // On a chain reorg, re-emit the block/transaction triggers of the block being erased with
  // removed=true, so subscribers can roll back. Only real-time (non-solidified) triggers were
  // ever emitted for this block, so postBlockTrigger(.., true) naturally no-ops in solidified
  // mode. Called in the erase loop before eraseBlock(), so the old head is still current head.
  private void reOrgBlockTrigger() {
    if (eventPluginLoaded
        && (EventPluginLoader.getInstance().isBlockLogTriggerEnable()
        || EventPluginLoader.getInstance().isTransactionLogTriggerEnable())) {
      logger.info("Switch fork occurred, post reOrgBlockTrigger.");
      try {
        BlockCapsule oldHeadBlock = chainBaseManager.getBlockById(
            getDynamicPropertiesStore().getLatestBlockHeaderHash());
        postBlockTrigger(oldHeadBlock, true);
      } catch (BadItemException | ItemNotFoundException e) {
        logger.error("Block header hash does not exist or is bad: {}.",
            getDynamicPropertiesStore().getLatestBlockHeaderHash());
      }
    }
  }

  private void clearSolidityContractTriggerCache(long blockNum) {
    if (eventPluginLoaded
        && (EventPluginLoader.getInstance().isSolidityEventTriggerEnable()
        || EventPluginLoader.getInstance().isSolidityLogTriggerEnable())) {
      Args.getSolidityContractLogTriggerMap().remove(blockNum);
      Args.getSolidityContractEventTriggerMap().remove(blockNum);
    }
  }

  private void postContractTrigger(final TransactionTrace trace, boolean remove, String blockHash) {
    boolean isContractTriggerEnable = EventPluginLoader.getInstance()
        .isContractEventTriggerEnable() || EventPluginLoader
        .getInstance().isContractLogTriggerEnable();
    boolean isSolidityContractTriggerEnable = EventPluginLoader.getInstance()
        .isSolidityEventTriggerEnable() || EventPluginLoader
        .getInstance().isSolidityLogTriggerEnable();
    if (eventPluginLoaded
        && (isContractTriggerEnable || isSolidityContractTriggerEnable)) {
      // be careful, trace.getRuntimeResult().getTriggerList() should never return null
      for (ContractTrigger trigger : trace.getRuntimeResult().getTriggerList()) {
        ContractTriggerCapsule contractTriggerCapsule = new ContractTriggerCapsule(trigger);
        contractTriggerCapsule.getContractTrigger().setRemoved(remove);
        contractTriggerCapsule.setLatestSolidifiedBlockNumber(getDynamicPropertiesStore()
            .getLatestSolidifiedBlockNum());
        contractTriggerCapsule.setBlockHash(blockHash);

        // Process synchronously to avoid race condition between async queue and
        // reOrgContractTrigger cache clearing. Performance is not impacted because
        // processTrigger() only enqueues events into the plugin's internal queue
        // without blocking on actual I/O.
        try {
          contractTriggerCapsule.processTrigger();
        } catch (Throwable throwable) {
          logger.warn("Post contract trigger failed.", throwable);
        }
      }
    }
  }

  private void prepareStoreFactory() {
    StoreFactory.init();
    StoreFactory.getInstance().setChainBaseManager(chainBaseManager);
  }

  public TransactionCapsule getTxFromPending(String txId) {
    AtomicReference<TransactionCapsule> transactionCapsule = new AtomicReference<>();
    Sha256Hash txHash = Sha256Hash.wrap(ByteArray.fromHexString(txId));
    pendingTransactions.forEach(tx -> {
      if (tx.getTransactionId().equals(txHash)) {
        transactionCapsule.set(tx);
        return;
      }
    });
    if (transactionCapsule.get() != null) {
      return transactionCapsule.get();
    }
    rePushTransactions.forEach(tx -> {
      if (tx.getTransactionId().equals(txHash)) {
        transactionCapsule.set(tx);
        return;
      }
    });
    return transactionCapsule.get();
  }

  public Collection<String> getTxListFromPending() {
    Set<String> result = new HashSet<>();
    pendingTransactions.forEach(tx -> {
      result.add(tx.getTransactionId().toString());
    });
    rePushTransactions.forEach(tx -> {
      result.add(tx.getTransactionId().toString());
    });
    return result;
  }

  public long getPendingSize() {
    long value = getPendingTransactions().size() + getRePushTransactions().size()
        + getPoppedTransactions().size();
    return value;
  }

  private void initLiteNode() {
    // When using bloom filter for transaction de-duplication,
    // it is possible to use trans for secondary confirmation.
    // Init trans db for liteNode if needed.
    long headNum = chainBaseManager.getDynamicPropertiesStore().getLatestBlockHeaderNumber();
    long recentBlockCount = chainBaseManager.getRecentBlockStore().size();
    long recentBlockStart = headNum - recentBlockCount + 1;
    boolean needInit = false;
    if (recentBlockStart == 0) {
      needInit = true;
    } else {
      try {
        chainBaseManager.getBlockByNum(recentBlockStart);
      } catch (ItemNotFoundException | BadItemException e) {
        needInit = true;
      }
    }

    if (needInit) {
      // copy transaction from recent-transaction to trans
      logger.info("Load trans for lite node.");

      TransactionCapsule item = new TransactionCapsule(Transaction.newBuilder().build());

      long transactionCount = 0;
      long minBlock = Long.MAX_VALUE;
      long maxBlock = Long.MIN_VALUE;
      for (Map.Entry<byte[], BytesCapsule> entry :
          chainBaseManager.getRecentTransactionStore()) {
        byte[] data = entry.getValue().getData();
        RecentTransactionItem trx =
            JsonUtil.json2Obj(new String(data), RecentTransactionItem.class);
        if (trx == null) {
          continue;
        }
        transactionCount += trx.getTransactionIds().size();
        long blockNum = trx.getNum();
        maxBlock = max(maxBlock, blockNum,
            chainBaseManager.getDynamicPropertiesStore().disableJavaLangMath());
        minBlock = min(minBlock, blockNum,
            chainBaseManager.getDynamicPropertiesStore().disableJavaLangMath());
        item.setBlockNum(blockNum);
        trx.getTransactionIds().forEach(
            tid -> chainBaseManager.getTransactionStore().put(Hex.decode(tid), item));
      }
      logger.info("Load trans complete, trans: {}, from = {}, to = {}.",
          transactionCount, minBlock, maxBlock);
    }
  }


  public void setBlockWaitLock(boolean waitFlag) {
    if (waitFlag) {
      blockWaitLock.incrementAndGet();
    } else {
      blockWaitLock.decrementAndGet();
    }
  }

  private boolean isBlockWaitingLock() {
    return blockWaitLock.get() > NO_BLOCK_WAITING_LOCK;
  }

  public TransactionInfoList getTransactionInfoByBlockNum(long blockNum) {
    TransactionInfoList.Builder transactionInfoList = TransactionInfoList.newBuilder();

    try {
      TransactionRetCapsule result = getTransactionRetStore()
              .getTransactionInfoByBlockNum(ByteArray.fromLong(blockNum));

      if (!Objects.isNull(result) && !Objects.isNull(result.getInstance())) {
        result.getInstance().getTransactioninfoList().forEach(
            transactionInfo -> transactionInfoList.addTransactionInfo(transactionInfo)
        );
      } else {
        Protocol.Block block = chainBaseManager.getBlockByNum(blockNum).getInstance();

        if (block != null) {
          List<Transaction> listTransaction = block.getTransactionsList();
          for (Transaction transaction : listTransaction) {
            TransactionInfoCapsule transactionInfoCapsule = getTransactionHistoryStore()
                    .get(Sha256Hash.hash(transaction.getRawData().toByteArray()));

            if (transactionInfoCapsule != null) {
              transactionInfoList.addTransactionInfo(transactionInfoCapsule.getInstance());
            }
          }
        }
      }
    } catch (BadItemException | ItemNotFoundException e) {
      logger.warn(e.getMessage());
    }

    return transactionInfoList.build();
  }

  public void close() {
    if (archiveDiskMonitor != null) {
      archiveDiskMonitor.shutdownNow();
    }
    historicalQueryAdmission.stop();
    stopRePushThread();
    stopRePushTriggerThread();
    EventPluginLoader.getInstance().stopPlugin();
    stopValidateSignThread();
    rewardViCalService.stop();
    closeCommonCheckpoint();
    closePathStateRoot();
    closeStateArchive();
    chainBaseManager.shutdown();
    revokingStore.shutdown();
    session.reset();
  }

  private void closeStateArchive() {
    StateArchiveRuntimeOwner runtime = stateArchiveRuntime;
    if (runtime == null) {
      return;
    }
    try {
      runtime.close();
      stateArchiveRuntime = null;
      archiveHistoryWriter = null;
    } catch (java.io.IOException failure) {
      throw new IllegalStateException("Failed to close State Archive runtime", failure);
    }
  }

  private void closeCommonCheckpoint() {
    CommonCheckpointRuntimeAttachment runtime = commonCheckpointRuntime;
    if (runtime == null) {
      return;
    }
    if (!(revokingStore instanceof SnapshotManager)) {
      throw new IllegalStateException("Common checkpoint runtime lost SnapshotManager ownership");
    }
    revokingStore.flushPending();
    ((SnapshotManager) revokingStore).detachCommonCheckpointRuntime(runtime);
    runtime.close();
    commonCheckpointRuntime = null;
    stateArchiveAppendMaterializer = null;
    stateArchiveServingLive = false;
  }

  private void updateStateArchiveServingMode(boolean syncSource) {
    // The serving worker now derives its lifecycle directly from committed History.
    stateArchiveServingLive = !syncSource;
  }

  private void closePathStateRoot() {
    PathStateRuntimeAttachment runtime = pathStateRuntime;
    if (runtime != null) {
      if (!(revokingStore instanceof SnapshotManager)) {
        throw new IllegalStateException("Path-state runtime lost SnapshotManager ownership");
      }
      ((SnapshotManager) revokingStore).detachPathStateRuntime(runtime);
      try {
        runtime.close();
      } catch (java.io.IOException failure) {
        throw new IllegalStateException("Failed to close PathState runtime", failure);
      }
      pathStateRuntime = null;
    }
    PathStateHead owner = pathStateSnapshotHead;
    pathStateSnapshotHead = null;
    if (owner != null) {
      try {
        owner.close();
      } catch (java.io.IOException failure) {
        throw new IllegalStateException("Failed to close path-state current head", failure);
      }
    }
  }

  private static class ValidateSignTask implements Callable<Boolean> {

    private TransactionCapsule trx;
    private CountDownLatch countDownLatch;
    private ChainBaseManager manager;

    ValidateSignTask(TransactionCapsule trx, CountDownLatch countDownLatch,
        ChainBaseManager manager) {
      this.trx = trx;
      this.countDownLatch = countDownLatch;
      this.manager = manager;
    }

    @Override
    public Boolean call() throws ValidateSignatureException {
      try {
        trx.validateSignature(manager.getAccountStore(), manager.getDynamicPropertiesStore());
      } catch (ValidateSignatureException e) {
        throw e;
      } finally {
        countDownLatch.countDown();
      }
      return true;
    }
  }
}
