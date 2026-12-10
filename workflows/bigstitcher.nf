include { DOWNLOAD          } from '../modules/local/download/main'
include { BIGSTITCHER_SPARK } from '../subworkflows/local/bigstitcher_spark'
include {
    get_values_as_collection;
    is_local_file;
    param_as_file;
} from '../nfutils/utils'

/*
~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~
    INPUT AND VARIABLES
~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~
*/

module = get_module(params.module)
module_params = params.module_params

/*
~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~
    IMPORT MODULES / SUBWORKFLOWS / FUNCTIONS
~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~
*/
include { softwareVersionsToYAML } from '../subworkflows/nf-core/utils_nfcore_pipeline'

/*
~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~
    RUN MAIN WORKFLOW
~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~
*/

workflow BIGSTITCHER {

    main:

    def ch_versions = Channel.empty()

    def bigstitcher_meta = [ id: "bigstitcher" ]
    def ch_data_inputs
    if (params.download_url) {
        // download the data first
        ch_data_inputs = Channel.of(params.download_url)
            | map { url ->
                log.debug "Download data from ${url}"
                if (!params.download_dir) {
                    error "Download directory not specified. Please set the download_dir parameter."
                }
                [ bigstitcher_meta, url, file(params.download_dir) ]
            }
            | DOWNLOAD
    } else {
        // input channel only has the metadata
        ch_data_inputs = Channel.of([ bigstitcher_meta ])
    }

    if (module.module_class) {
        def bigstitcher_inputs = ch_data_inputs
            .multiMap {
                def (meta, downloaded_data_dir) = it
                def data_files = []
                def module_args = []
                if (downloaded_data_dir) {
                    data_files << downloaded_data_dir
                }
                if (params.xml) {
                    if (is_local_file(params.xml)) {
                        // only add it as a file if it's a local file
                        data_files << param_as_file(params.xml).parent
                    }
                    // xml inputs are always passed using '-x' flag
                    module_args << '-x' << param_as_file(params.xml)
                }

                if (params.output) {
                    if (is_local_file(params.output)) {
                        data_files << param_as_file(params.output).parent
                    }
                    // outputs are always passed using '-o' flag
                    module_args << '-o' << param_as_file(params.output)
                }

                // xml output
                if (params.xmlout) {
                    if (is_local_file(params.xmlout)) {
                        // add the parent file because the output does not exist
                        // so an attempt to mount it would result in an error
                        data_files << param_as_file(params.xmlout).parent
                    }
                    module_args << '-xo' << param_as_file(params.xmlout)
                }

                if (module_params) {
                    module_args << module_params
                } else {
                    // check for single flag module parameter that needs to be set
                    if (params.multiRes) module_args << '--multiRes'
                    if (params.preserveAnisotropy) module_args << '--preserveAnisotropy'
                    if (params.bdv) module_args << '--bdv'
                }

                if (params.input_data_files) {
                    get_values_as_collection(params.input_data_files).forEach { f ->
                        data_files << param_as_file(f)
                    }
                }

                log.debug "BigStitcher input: ${meta}, ${module.module_class} ${module_args}, data files: ${data_files}"
                data_inputs: [ meta, data_files ]
                module_inputs: [ meta, module.module_class, module_args ]
            }

        // Enable Spark event logging when spark_event_log is true.
        // Event logs land in ${work_dir}/${sessionId}/spark/${meta.id}/events/
        // Spark 4.x turns the master's REST submission server on by default, and the Master refuses to start with
        // it beside spark.authenticate.secret (Master.scala:138-143 at v4.1.2), which a caller may set per launch
        // (prepipe does, through SPARK_DAEMON_JAVA_OPTS). Off is Spark 3.x's default, so this changes nothing there.
        def spark_extra_config = ['spark.master.rest.enabled': 'false']
        if (params.spark_event_log) {
            spark_extra_config['spark.eventLog.enabled'] = 'true'
            // eventLog.dir is set per-task in PREPARE_SPARK_CONFIG using spark.work_dir
            // Spark 4.x rolls and compresses event logs by default (eventlog_v2_*/events_*, zstd), which a reader of
            // one plain app-* file per application cannot read. Both off are Spark 3.x's defaults.
            spark_extra_config['spark.eventLog.rolling.enabled'] = 'false'
            spark_extra_config['spark.eventLog.compress'] = 'false'
        }

        BIGSTITCHER_SPARK(
            bigstitcher_inputs.data_inputs,
            bigstitcher_inputs.module_inputs,
            spark_extra_config,
            params.distributed && module.parallelizable,
            file("${params.work_dir}/${workflow.sessionId}"),
            params.spark_workers,
            params.min_spark_workers,
            params.spark_worker_cpus,
            params.spark_mem_gb_per_cpu,
            params.spark_driver_cpus,
            params.spark_driver_mem_gb
        )
    }

    //
    // Collate and save software versions
    //
    softwareVersionsToYAML(ch_versions)
        .collectFile(
            storeDir: "${params.publishdir}/pipeline_info",
            name: 'nf_core_'  +  'bigstitcher_software_'  + 'versions.yml',
            sort: true,
            newLine: true
        ).set { ch_collated_versions }

    emit:
    versions = ch_collated_versions  // channel: [ path(versions.yml) ]
}

//
// Get the module Java class for the given module name
//
def get_module(module) {
    switch(module) {
        case 'affine-fusion':
            return [
                // SparkAffineFusion before BigStitcher-Spark 0.1.0, SparkFusion from 0.1.0 on: the image decides
                module_class: params.affine_fusion_class,
                parallelizable: true
            ]
        case 'clear-interestpoints':
            return [
                module_class: 'net.preibisch.bigstitcher.spark.ClearInterestPoints',
                parallelizable: true,
            ]
        case 'clear-registrations':
            return [
                module_class: 'net.preibisch.bigstitcher.spark.ClearRegistrations',
                parallelizable: true,
            ]
        case 'create-container':
            return [
                module_class: 'net.preibisch.bigstitcher.spark.CreateFusionContainer',
                parallelizable: false,
            ]
        case 'detect-interestpoints':
            return [
                module_class: 'net.preibisch.bigstitcher.spark.SparkInterestPointDetection',
                parallelizable: true,
            ]
        case 'downsample':
            return [
                module_class: 'net.preibisch.bigstitcher.spark.SparkDownsample',
                parallelizable: true,
            ]
        case 'download-only':
            return [
                module_class: '',
                parallelizable: false,
            ]
        case 'match-interestpoints':
            return [
                module_class: 'net.preibisch.bigstitcher.spark.SparkGeometricDescriptorMatching',
                parallelizable: true,
            ]
        case 'nonrigid-fusion':
            return [
                module_class: 'net.preibisch.bigstitcher.spark.SparkNonRigidFusion',
                parallelizable: true
            ]
        case 'resave':
            return [
                module_class: 'net.preibisch.bigstitcher.spark.SparkResaveN5',
                parallelizable: true,
            ]
        case 'solver':
            return [
                module_class: 'net.preibisch.bigstitcher.spark.Solver',
                parallelizable: true
            ]
        case 'stitching':
            return [
                module_class: 'net.preibisch.bigstitcher.spark.SparkPairwiseStitching',
                parallelizable: true
            ]
        default:
            error "Unsupported module: ${module}"
    }
}
