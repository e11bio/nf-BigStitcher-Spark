process PREPARE_SPARK_CONFIG {
    label 'process_single'
    container 'ghcr.io/janeliascicomp/spark:3.3.2-scala2.12-java17-ubuntu24.04'

    input:
    tuple val(meta), val(spark), path(spark_work_dir)
    val(spark_config)

    output:
    tuple val(meta), val(spark), env(full_spark_work_dir), emit: spark_inputs
    env(spark_config_filepath)                           , emit: spark_config_file

    script:
    def spark_local_dir = task.ext.spark_local_dir
        ? file(task.ext.spark_local_dir)
        : "/tmp/spark-${workflow.sessionId}"

    def spark_config_content = spark_config.inject('# Spark configuration') { acc, k, v ->
        "${acc}\n${k}=${v}"
    }
    """
    full_spark_local_dir=\$(readlink -m ${spark_local_dir})
    full_spark_work_dir=\$(readlink -m ${spark_work_dir})
    if [[ ! -e \${full_spark_work_dir} ]] ; then
        echo "Create spark work directory ${spark_work_dir} -> \${full_spark_work_dir}"
        mkdir -p \${full_spark_work_dir}
    else
        echo "Spark work directory: \${full_spark_work_dir} - already exists"
    fi
    spark_config_filepath="\${full_spark_work_dir}/spark-defaults.conf"
    echo "Create spark config file \${spark_config_filepath}"
    echo "${spark_config_content}" > \${spark_config_filepath}
    echo "spark.local.dir=\${full_spark_local_dir}" >> \${spark_config_filepath}
    # If event logging is enabled, set the event log dir OUTSIDE the spark work dir.
    # The worker cleanup (spark.worker.cleanup.enabled=true) deletes everything inside
    # the spark work dir, so event logs must be placed in a sibling directory.
    if grep -q 'spark.eventLog.enabled=true' \${spark_config_filepath}; then
        mkdir -p \${full_spark_work_dir}/../spark-event-logs
        echo "spark.eventLog.dir=\${full_spark_work_dir}/../spark-event-logs" >> \${spark_config_filepath}
    fi
    """
}

process SPARK_STARTMANAGER {
    label 'process_long'
    container 'ghcr.io/janeliascicomp/spark:3.3.2-scala2.12-java17-ubuntu24.04'

    input:
    tuple val(meta), val(spark), path(spark_work_dir)

    output:
    tuple val(meta), val(spark), env(full_spark_work_dir)

    when:
    task.ext.when == null || task.ext.when

    script:
    def args = task.ext.args ?: ''
    def spark_local_dir = task.ext.spark_local_dir
        ? file(task.ext.spark_local_dir)
        : "/tmp/spark-${workflow.sessionId}"
    def sleep_secs = task.ext.sleep_secs ?: '1'
    def spark_config_filepath = "\${full_spark_work_dir}/spark-defaults.conf"
    def spark_master_log_file = "\${full_spark_work_dir}/sparkmaster.log"
    def terminate_file_name = "\${full_spark_work_dir}/terminate-spark"
    def container_engine = workflow.containerEngine
    """
    full_spark_local_dir=\$(readlink -m ${spark_local_dir})
    full_spark_work_dir=\$(readlink -m ${spark_work_dir})
    if [[ ! -e \${full_spark_work_dir} ]] ; then
        echo "Create spark work directory ${spark_work_dir} -> \${full_spark_work_dir}"
        mkdir -p \${full_spark_work_dir}
    else
        echo "Spark work directory: \${full_spark_work_dir} - already exists"
    fi

    CMD=(
        /opt/scripts/startmanager.sh
        "\${full_spark_local_dir}"
        "\${full_spark_work_dir}"
        "$spark_master_log_file"
        "$spark_config_filepath"
        "$terminate_file_name"
        "$args"
        $sleep_secs
        $container_engine
    )
    echo "CMD: \${CMD[@]}"
    (exec "\${CMD[@]}")
    """
}

process SPARK_WAITFORMANAGER {
    label 'process_single'
    container 'ghcr.io/janeliascicomp/spark:3.3.2-scala2.12-java17-ubuntu24.04'
    // NOTE: conf/bigstitcher.config GOVERNS this. A config directive overrides a
    // process one, and a blanket `withName:"(.*)?BIGSTITCHER_SPARK.*:.*"` there
    // set `errorStrategy = 'terminate'` for every process in this file -- so what
    // is written here was dead from that selector's introduction until 2026-09-12,
    // and the retry below never ran. The config now restates it per process;
    // change it THERE, and keep the two in step.
    errorStrategy { task.exitStatus == 2
        ? 'retry' // retry on a timeout to prevent the case when the waiter is started before the master and master never gets its chance
        : 'terminate'
    }
    maxRetries 20

    input:
    tuple val(meta), val(spark), path(spark_work_dir)

    output:
    tuple val(meta), val(spark), env(full_spark_work_dir), env(spark_uri)

    when:
    task.ext.when == null || task.ext.when

    script:
    def sleep_secs = task.ext.sleep_secs ?: '1'
    def max_wait_secs = task.ext.max_wait_secs ?: '3600'
    def spark_master_log_name = "\${full_spark_work_dir}/sparkmaster.log"
    def terminate_file_name = "\${full_spark_work_dir}/terminate-spark"
    """
    full_spark_work_dir=\$(readlink -m ${spark_work_dir})

    CMD=(
        /opt/scripts/waitformanager.sh
        "$spark_master_log_name"
        "$terminate_file_name"
        $sleep_secs
        $max_wait_secs
    )

    echo "CMD: \${CMD[@]}"
    (exec "\${CMD[@]}")

    spark_uri=\$(cat spark_uri)

    echo "Export spark URI: \${spark_uri}"
    """
}

process SPARK_STARTWORKER {
    label 'process_long'
    container 'ghcr.io/janeliascicomp/spark:3.3.2-scala2.12-java17-ubuntu24.04'
    cpus { spark.worker_cores }
    memory { spark.slurm_worker_memory }

    input:
    tuple val(meta), val(spark), path(spark_work_dir), val(worker_id)
    path(data_paths, stageAs: '?/*')

    output:
    tuple val(meta), val(spark), env(full_spark_work_dir), val(worker_id)

    when:
    task.ext.when == null || task.ext.when

    script:
    def args = task.ext.args ?: ''
    def sleep_secs = task.ext.sleep_secs ?: '1'
    def spark_worker_log_file = "\${full_spark_work_dir}/sparkworker-${worker_id}.log"
    def spark_config_filepath = "\${full_spark_work_dir}/spark-defaults.conf"
    def terminate_file_name = "\${full_spark_work_dir}/terminate-spark"
    def worker_memory = spark.worker_memory.replace(" KB",'').replace(" MB",'').replace(" GB",'').replace(" TB",'')
    def container_engine = workflow.containerEngine
    """
    full_spark_work_dir=\$(readlink -m ${spark_work_dir})

    CMD=(
        /opt/scripts/startworker.sh
        "\${full_spark_work_dir}"
        "${spark.uri}"
        "$worker_id"
        "${spark.worker_cores}"
        "${worker_memory}"
        "$spark_worker_log_file"
        "$spark_config_filepath"
        "$terminate_file_name"
        "$args"
        "$sleep_secs"
        "$container_engine"
    )
    echo "CMD: \${CMD[@]}"
    (exec "\${CMD[@]}")
    """
}

process SPARK_WAITFORWORKER {
    label 'process_single'
    container 'ghcr.io/janeliascicomp/spark:3.3.2-scala2.12-java17-ubuntu24.04'
    // retry on a timeout to prevent the case when the waiter is started
    // before the worker and the worker never gets its chance
    //
    // A worker beyond the floor is OPPORTUNISTIC: it joins if it arrives, and its
    // waiter giving up must not take the run down with it. Before this, every
    // waiter was individually fatal, so a step could run its module for an hour on
    // the workers it had and then be killed by the stragglers that never placed -
    // which is what happened to JM238_M3x10_minr_pcctest's phase_correlation on
    // 2026-08-14: five workers never placed, their waiters polled the full
    // max_wait_secs and exited 1, and the pipeline died an hour after the module
    // had started.
    //
    // `ignore` MUST NOT be read on its own. It is safe ONLY because the floor is
    // enforced collectively on the count that registered (see the spark_context
    // wiring below); without that check this turns a loud failure into a silent
    // success, which is strictly worse.
    //
    // NOTE: conf/bigstitcher.config GOVERNS this, as for the manager above -- a
    // config directive overrides a process one. Change it THERE and keep the two
    // in step; what is written here alone has no effect.
    errorStrategy { task.exitStatus == 2 ? 'retry' : 'ignore' }
    maxRetries 20

    input:
    tuple val(meta), val(spark), path(spark_work_dir), val(worker_id)

    output:
    tuple val(meta), val(spark), env(full_spark_work_dir), val(worker_id)

    when:
    task.ext.when == null || task.ext.when

    script:
    def sleep_secs = task.ext.sleep_secs ?: '1'
    def max_wait_secs = task.ext.max_wait_secs ?: '3600'
    def spark_worker_log_file = "\${full_spark_work_dir}/sparkworker-${worker_id}.log"
    def terminate_file_name = "\${full_spark_work_dir}/terminate-spark"
    """
    full_spark_work_dir=\$(readlink -m ${spark_work_dir})

    CMD=(
        /opt/scripts/waitforworker.sh
        "${spark.uri}"
        "$spark_worker_log_file"
        "$terminate_file_name"
        $sleep_secs
        $max_wait_secs
    )
    (exec "\${CMD[@]}")
    """
}

process SPARK_CLEANUP {
    label 'process_single'
    container 'ghcr.io/janeliascicomp/spark:3.3.2-scala2.12-java17-ubuntu24.04'

    input:
    tuple val(meta), val(spark), path(spark_work_dir)

    output:
    tuple val(meta), val(spark)

    script:
    """
    full_spark_work_dir=\$(readlink -m ${spark_work_dir})

    find \${full_spark_work_dir} -name app.jar -exec rm {} \\;
    """
}

/**
 * Prepares a Spark context using either a distributed cluster or single process
 * as specified by the `spark_cluster` parameter.
 */
workflow SPARK_START {
    take:
    ch_meta               // channel: [ meta, [data_paths] ]
    config                // map: spark configuration options
    spark_cluster         // boolean: use a distributed cluster?
    working_dir           // path: shared storage path for worker communication
    spark_workers         // int: number of workers in the cluster (ignored if spark_cluster is false)
    min_workers           // int: number of minimum required workers
    spark_worker_cpus     // int: number of cores per worker
    spark_gb_per_cpu      // int: number of GB of memory per worker core
    spark_driver_cpus     // int: number of cores for the driver
    spark_driver_mem_gb   // int: number of GB of memory for the driver

    main:
    // create a Spark context for each meta
    def n_spark_workers = spark_workers ?: 1

    def spark_config = config + [
        'spark.rpc.askTimeout': '300s',
        'spark.storage.blockManagerHeartBeatMs': '30000',
        'spark.rpc.retry.wait': '30s',
        'spark.kryoserializer.buffer.max': '1024m',
        'spark.core.connection.ack.wait.timeout': '600s',
        'spark.driver.maxResultSize': '0',
        'spark.worker.cleanup.enabled': 'true',
    ]

    def spark_inputs = ch_meta
    | map {
        def (meta) = it // ch_meta: [ meta, [data_paths] ] - ignore data_paths
        def spark_work_dir = file("${working_dir}/spark/${meta.id}")
        def spark = [
            work_dir: spark_work_dir,
            workers: n_spark_workers,
            worker_cores: spark_worker_cpus ?: 1,
            driver_cores: spark_driver_cpus ?: 1,
            driver_memory: "${spark_driver_mem_gb ?: (spark.driver_cores * spark_gb_per_cpu)} GB",
            parallelism: (n_spark_workers * spark_worker_cpus),
            worker_memory: (spark_worker_cpus * spark_gb_per_cpu + 1)+" GB", // 1 GB of overhead for Spark, the rest for executors
            executor_memory: (spark_worker_cpus * spark_gb_per_cpu)+" GB",
            // SLURM memory includes JVM/container overhead: max(2GB, 10% of executor memory)
            // to avoid OverMemoryKill from off-heap, GC, metaspace, etc.
            slurm_worker_memory: (spark_worker_cpus * spark_gb_per_cpu + 1 + Math.max(2, (int) Math.ceil(spark_worker_cpus * spark_gb_per_cpu * 0.10)))+" GB",
            slurm_driver_memory: ((spark_driver_mem_gb ?: (spark_driver_cpus * spark_gb_per_cpu)) + Math.max(2, (int) Math.ceil((spark_driver_mem_gb ?: (spark_driver_cpus * spark_gb_per_cpu)) * 0.10)))+" GB",
        ]
        def r = [
            meta,
            spark,
            spark_work_dir,
        ]
        log.debug "Prepare to start spark: $r"
        r
    }

    PREPARE_SPARK_CONFIG(spark_inputs, spark_config)

    if (spark_cluster) {
        // start the Spark manager
        // this runs indefinitely until SPARK_TERMINATE is called
        SPARK_STARTMANAGER(PREPARE_SPARK_CONFIG.out.spark_inputs)

        // start a watcher that waits for the manager to be ready
        SPARK_WAITFORMANAGER(PREPARE_SPARK_CONFIG.out.spark_inputs)

        // prepare all arguments for all workers
        def meta_workers_with_data = SPARK_WAITFORMANAGER.out
        | join(ch_meta, by:0) // join with ch_meta to get the data files in order to mount them in the workers
        | flatMap {
            def (meta, spark, spark_work_dir, spark_uri, data_paths) = it
            log.debug "Spark manager available: ${meta}: ${spark} using spark work dir: ${spark_work_dir}"
            spark.uri = spark_uri
            def worker_list = 1..spark.workers
            worker_list.collect { worker_id ->
                [ meta, spark, spark_work_dir, worker_id, data_paths ]
            }
        }
        | multiMap {
            def (meta, spark, spark_work_dir, worker_id, data_paths) = it
            log.debug "Spark worker input: $it"
            worker: [ meta, spark, spark_work_dir, worker_id ]
            data: data_paths
        }

        // start workers
        // these run indefinitely until SPARK_TERMINATE is called
        SPARK_STARTWORKER(
            meta_workers_with_data.worker,
            meta_workers_with_data.data,
        )
        // `remainder: true` so cleanup still runs when a worker never places: a bare
        // `size:` discards the incomplete group, and the app.jar copies then stay
        // behind. Masked until now only because full placement has been the norm.
        SPARK_STARTWORKER.out.groupTuple(by:[0,1,2], size: n_spark_workers, remainder: true)
        | map {
            def (meta, spark, spark_work_dir, worker_ids) = it
            // worker_ids are not needed for cleanup process
            [ meta, spark, spark_work_dir ]
        }
        | SPARK_CLEANUP // when workers exit they should clean up after themselves

        // The FLOOR: proceed once this many workers have registered. Anything
        // beyond it is opportunistic (see SPARK_WAITFORWORKER's errorStrategy).
        def needed_workers = min_workers <= 0 || min_workers > n_spark_workers
                                ? n_spark_workers
                                : min_workers

        // Enforced on the COUNT, never per worker: which workers arrive is not
        // knowable in advance, so a per-index rule ("workers 1..floor are
        // required") would fail a run that got fifteen of sixteen because the one
        // that never placed happened to be number 1.
        //
        // `remainder: true` is load-bearing. Without it an incomplete group is
        // DISCARDED at channel completion, so a floor that is never met emits
        // nothing at all - the module never runs and the workflow reports success
        // having done nothing. Carrying the short group is what lets it become an
        // explicit error instead of a silence.
        def registered_workers = SPARK_WAITFORWORKER(meta_workers_with_data.worker)
        | groupTuple(by: [0,1], size: needed_workers, remainder: true)

        // Joined onto ch_meta, which holds exactly one item per run, so the case
        // where NO worker registered - which leaves the group channel with no item
        // for that key at all, remainder or not - is still seen and still fails.
        // The first full group pairs immediately, so reaching the floor still
        // starts the module promptly; later groups find no partner and are
        // dropped, as they were before.
        spark_context = ch_meta
        | join(registered_workers, by: 0, remainder: true)
        | map {
            def meta = it[0]
            def spark = it[2]
            def worker_ids = it[4]
            def placed = worker_ids instanceof List ? worker_ids.size()
                       : worker_ids == null ? 0
                       : 1
            if (spark == null || placed < needed_workers) {
                error """\
                    |Spark cluster for ${meta.id ?: meta} did not reach its worker floor.
                    |  asked for : ${n_spark_workers} workers
                    |  floor     : ${needed_workers}
                    |  registered: ${placed}
                    |Workers beyond the floor are opportunistic and never fail a run; the floor
                    |itself is a hard requirement, so this stops here rather than running the
                    |step underprovisioned. A shortfall is either transient (the cluster is busy
                    |and the ask would fit on an empty one) or structural (it would not fit even
                    |empty) - prepipe's capacity guard computes that split and is the right place
                    |to read it.""".stripMargin()
            }
            log.debug "Create distributed Spark context: ${meta}, ${spark} (${placed} of ${n_spark_workers} workers)"
            [ meta, spark ]
        }
    } else {
        // when running locally, the driver needs enough resources to run a spark worker
        spark_context = PREPARE_SPARK_CONFIG.out.spark_inputs.map {
            def (meta, spark, spark_work_dir) = it
            spark.workers = 1
            spark.driver_cores = spark_driver_cpus + spark_worker_cpus
            def local_driver_mem = 2 + spark_worker_cpus * spark_gb_per_cpu
            spark.driver_memory = local_driver_mem + " GB"
            spark.slurm_driver_memory = (local_driver_mem + Math.max(2, (int) Math.ceil(local_driver_mem * 0.10))) + " GB"
            spark.uri = 'local[*]'
            log.debug "Create local Spark context: ${meta}, ${spark}"
            [ meta, spark ]
        }
    }

    emit:
    spark_context // channel: [ val(meta), val(spark) ]
}
