from airflow.sdk import task, dag, task_group, Param, get_current_context
from airflow.sdk import PokeReturnValue
from airflow.providers.cncf.kubernetes.operators.pod import KubernetesPodOperator
from datetime import datetime
from kubernetes.client import models as k8s
from airflow.sdk.execution_time.task_runner import RuntimeTaskInstance

PVC_NAME = 'pvc-pic' # CHANGE ME
IMAGE_NAME = 'gabinsc/sputnipic:with-ml' # CHANGE ME

MOUNT_PATH = '/data'
VOLUME_KEY  = 'volume-pic'

CLASSIFY_EVERY = 60 # seconds between two trajectory classifications (tracker poke interval)

params = {
    'inputlist': ['GEM_2D', 'GEM_3D', 'GEM_3D_small', 'GEM_2D_tracking'],
}

@task
def list_inputs(params=None):
    return [ [f'out/{sim_name}/sim.inp'] for sim_name in params['inputlist'] ]

@dag(
    start_date=datetime(2021, 1, 1),
    schedule=None,
    params=params,

    # allow for passing lists in templated fields
    render_template_as_native_obj=True
)
def pic():
    import os.path

    volume = k8s.V1Volume(
        name=VOLUME_KEY,
        persistent_volume_claim=k8s.V1PersistentVolumeClaimVolumeSource(claim_name=PVC_NAME),
    )
    volume_mount = k8s.V1VolumeMount(mount_path=MOUNT_PATH, name=VOLUME_KEY)

    # define a generic container, which can be used for all tasks
    container = k8s.V1Container(
        name='pic-container',
        image=IMAGE_NAME,
        image_pull_policy='Always',
        working_dir=MOUNT_PATH,

        volume_mounts=[volume_mount]
    )
    pod_spec      = k8s.V1PodSpec(containers=[container], volumes=[volume])
    full_pod_spec = k8s.V1Pod(metadata=k8s.V1ObjectMeta(), spec=pod_spec)

    # 1 - Prepare input
    prepare_inputs = KubernetesPodOperator(
        task_id='prepare_inputs',
        full_pod_spec=full_pod_spec,

        cmds=['/pic/scripts/prepare_inputs.sh'],
        arguments="{{ params['inputlist'] }}",
    )

    # 2a - Launch PIC simulations
    picexec = KubernetesPodOperator.partial(
        task_id='pic-worker',
        full_pod_spec=full_pod_spec,

        cmds = ['/pic/sputniPIC'],
    ).expand(arguments=list_inputs())

    # 2b - Track the progress of all simulations; at each poke, classify electron
    #      trajectories (ML) in a pod, its output goes to this task's log
    @task.sensor(task_id='track-and-classify', poke_interval=CLASSIFY_EVERY, mode='reschedule')
    def tracker(dag_run, params=None):
        # fix for Airflow 3
        res = RuntimeTaskInstance.get_task_states(dag_run.dag_id, run_ids=[dag_run.run_id], task_ids=['clean'])

        # format for res: { run_id: {task_id: state} }
        for v in res.values():
            state = v.get('clean')

            # if the state is not `None`, it means that all workers are done
            if state is not None:
                return PokeReturnValue(is_done=True)

        # simulations are running: report progress, and classify trajectories
        classify = KubernetesPodOperator(
            task_id='classify',
            full_pod_spec=full_pod_spec,

            cmds = ['/pic/scripts/tracker.py'],
            arguments = params['inputlist'],
            reattach_on_restart = False,
        )
        try:
            classify.execute(get_current_context())
        except Exception as e:
            # a failed classification should not stop the tracking
            print(f'classification failed: {e}')

        return PokeReturnValue(is_done=False)

    track = tracker()

    # 3 - end of the workflow
    clean = KubernetesPodOperator(
        task_id='clean',
        full_pod_spec=full_pod_spec,

        trigger_rule = 'all_done',
        cmds = ['/pic/scripts/end_exec.sh'],
    )

    prepare_inputs >> picexec >> clean
    prepare_inputs >> track

pic()
