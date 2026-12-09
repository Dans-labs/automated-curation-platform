import json
import logging
import mimetypes
import os
import subprocess
import time
import uuid
from datetime import datetime, timezone
from requests_toolbelt import MultipartEncoder, MultipartEncoderMonitor
from pypdf import PdfWriter
import re
import jmespath
import requests
from simple_file_checksum import get_checksum
from starlette import status

from src.acp.bridge import Bridge, TargetDataModel
from src.acp.commons import (
    app_settings,
    transform,
    handle_deposit_exceptions, dmz_dataverse_headers, zip_a_zipfile_with_progress, transform_xml,
    processed_metadata_handler, validate_json, delete_symlink_and_target, transform_to_bytes
)
from src.acp.db.dbz import StateVersion, DataFile, DepositStatus, MetadataType, AccessLevel, DataFileState, \
    IngestFileStatus
from src.acp.models.bridge_output_model import IdentifierItem, IdentifierProtocol, TargetResponse, ResponseContentType

def resolve_mime_type(file_name: str, db_mime: str | None = None) -> str:
    """Best MIME type for an upload: guessed from the file name first,
    then the DB value if it looks like a real MIME type, else octet-stream."""
    guessed, _ = mimetypes.guess_type(file_name)
    for candidate in (guessed, db_mime):
        if candidate and "/" in candidate and candidate != "application/octet-stream":
            return candidate
    return "application/octet-stream"

def response_error_detail(response) -> str:
    try:
        body = json.dumps(response.json())
    except ValueError:
        body = response.text[:2000]
    return f'HTTP {response.status_code} {response.reason}: {body}'

class DataverseIngester(Bridge):
    """
    Class for ingesting metadata and files into Dataverse.
    The following is an example of the configuration for the Dataverse ingester in Repository Assistant:
    "dataset-metadata.json" is the default name for the dataverse metadata. It corresponds to the repoassistant configuration.
    "transformed-metadata": [
                        {
                           "name": "dataset-metadata.json",
                            "transformer-url": "http://localhost:1745/transform/ohsmart-form-metadata-to-DV-metadata-v4.xsl",
                            "target-dir": "metadata"
                        }

    "dataset-metadata.json" is the default name for the dataverse metadata. It corresponds to the repoassistant configuration.
    "transformed-metadata": [
                         {
                             "name": "dataset-files.json",
                          "transformer-url": "http://localhost:1745/transform/ohsmart-form-metadata-to-DV-metadata-v4.xsl",
                             "target-dir": "metadata"
                        }
    Methods:
        execute(): Executes the ingestion process and returns the result as a BridgeOutputDataModel.
    """

    @handle_deposit_exceptions
    def job(self) -> TargetDataModel:

        target_repo_response = TargetResponse(url=self.target.target_url)
        tdm = TargetDataModel(response=target_repo_response)
        dv_headers = dmz_dataverse_headers('API_KEY', self.target.password)
        if self.dataset_rec.metadata_type == MetadataType.JSON:
            md_json = json.loads(self.dataset_rec.metadata_content)

            if self.target.input:
                input_from_prev_target = self.db_manager.find_target_repo(self.dataset_id, self.target.input.from_target_name)
                md_json[self.target.input.from_target_name] = json.loads(input_from_prev_target.target_service_response)['response']['identifiers'][0]['value']
                self.dataset_rec.metadata_content = json.dumps(md_json, indent=2)
                self.db_manager.update_dataset(self.dataset_rec)

            if self.target.metadata:
                files_metadata = jmespath.search('"file-metadata"[*]', md_json)
                if self.target.metadata.transformed_metadata:
                    # When transformed metadata is available, transform the metadata
                    # Add generated files to the metadata
                    generated_files, files_metadata, merged_embargoes = self.__create_generated_files(files_metadata)
                    for gf in generated_files:
                        entry = {"name": gf.name, "mimetype": gf.mime_type,
                                "private": gf.access_level == AccessLevel.PRIVATE,
                                "size": gf.size, "state": "generated"}
                        if gf.name in merged_embargoes:
                            entry["embargo"] = merged_embargoes[gf.name]
                        files_metadata.append(entry)
                    if generated_files:
                        self.db_manager.insert_datafiles(self.dataset_id, generated_files)

                    if files_metadata:
                        md_json["file-metadata"] = files_metadata

                if self.target.metadata.processed_metadata:
                    # When processed metadata is available, process the metadata
                    md_json = processed_metadata_handler(self.target.metadata.processed_metadata, md_json)

                for file in self.db_manager.find_non_registered_files(dataset_id=self.dataset_id):
                    escaped_file_name = file.name.replace('"', '\\"')
                    f_json = jmespath.search(f'[?name == `{escaped_file_name}`]', files_metadata)
                    f_json[0]["mimetype"] = file.mime_type
                    f_json[0]["size"] = file.size

            str_updated_metadata = json.dumps(md_json, indent=4)
            self.dataset_rec.metadata_content = str_updated_metadata

            self.db_manager.update_dataset(self.dataset_rec)
        else:
            str_updated_metadata = self.dataset_rec.metadata_content

        logging.info(f"str_updated_metadata_json: {str_updated_metadata}")

        # The metadata will be transformed if name is "dataset-metadata.json" and the transformed metadata is available.
        try:
            str_dv_metadata = self.__transform_metadata_to_dataverse_json(str_updated_metadata,
                                                                          app_settings.get("DV_METADATA", "dataset-metadata.json"),
                                                                          self.dataset_rec.metadata_type)
        except ValueError as e:
            tdm.deposited_metadata = str(e)
            tdm.deposit_status = DepositStatus.ERROR
            return tdm
        if self.dataset_rec.metadata_type == MetadataType.JSON:
            tdm.payload = json.loads(str_dv_metadata)
            # TOOD tdm.payload for other than json metadata

        logging.info(f'deposit to "{self.target.target_url}"')
        # If the target URL has parameters, replace the placeholder with the dataset PID. It corresponds to the repoassistant configuration.
        # "target-url-params": "pid=$PID&release=no",
        if self.target.target_url_params:
            self.target.target_url += "?" + self.target.target_url_params.replace("$PID", md_json["datasetVersion"]["datasetPersistentId"])

        if self.dataset_rec.status == StateVersion.RESUBMIT:
            dv_response, pid = self.__process_resubmit_dataset(dv_headers, str_dv_metadata, str_updated_metadata, tdm)
            self.db_manager.delete_dataset_backups_by_dataset_id(self.dataset_id)
        else:
            dv_response, pid = self.__process_submit_dataset(dv_headers, str_dv_metadata, str_updated_metadata,
                                                             target_repo_response, tdm)

        self.db_manager.update_dataset_metadata_content(self.dataset_id, str_updated_metadata)
        current_time = datetime.now(timezone.utc).isoformat()
        tdm.deposit_time = current_time
        target_repo_response.content = dv_response.json()
        target_repo_response.content_type = ResponseContentType.JSON
        target_repo_response.status_code = dv_response.status_code

        dv_resp_deposited = requests.get(f'{self.target.base_url}/api/datasets/:persistentId/?persistentId={pid}',
                                   headers=dv_headers, data=str_dv_metadata)
        if dv_resp_deposited.status_code == 200:
            tdm.deposited_metadata = dv_resp_deposited.json()
        else:
            logging.info(f"Error: {dv_resp_deposited.text} status code: {dv_resp_deposited.status_code}")
            pass #TODO: Handle this case

        tdm.response = target_repo_response
        return tdm

    def __post_file(self, url, file_rec, mime, json_data, headers):
        """Stream a file to Dataverse as multipart without loading it into memory."""
        start = time.perf_counter()
        last_logged_at = start
        last_bucket = 0

        def log_progress(monitor: MultipartEncoderMonitor) -> None:
            nonlocal last_logged_at, last_bucket
            now = time.perf_counter()
            progress = monitor.bytes_read * 100 / monitor.len
            bucket = int(progress // 5)
            if bucket > last_bucket or (bucket < 20 and now - last_logged_at >= 30):
                logging.info(
                    "Dataverse upload progress: dataset_id=%s file=%s bytes_read=%s/%s "
                    "progress=%.1f%% elapsed=%.2fs",
                    self.dataset_id, file_rec.name, monitor.bytes_read, monitor.len,
                    progress, now - start,
                )
                if bucket == 20:
                    logging.info(
                        "Dataverse upload body fully read; awaiting response: dataset_id=%s file=%s",
                        self.dataset_id, file_rec.name,
                    )
                last_bucket = bucket
                last_logged_at = now

        with open(file_rec.path, 'rb') as f:
            enc = MultipartEncoder(fields={
                'file': (file_rec.name, f, mime),
                'jsonData': json.dumps(json_data),
            })
            monitor = MultipartEncoderMonitor(enc, log_progress)
            timeout = app_settings.get("DATAVERSE_RESPONSE_TIMEOUT", 360000)
            logging.info(
                "Dataverse upload started: dataset_id=%s file=%s multipart_bytes=%s "
                "progress=0%% timeout=%ss",
                self.dataset_id, file_rec.name, monitor.len, timeout,
            )
            try:
                response = requests.post(
                    url,
                    data=monitor,
                    headers={**headers, 'Content-Type': monitor.content_type},
                    timeout=timeout,
                )
            except requests.RequestException:
                logging.exception(
                    "Dataverse upload request failed: dataset_id=%s file=%s bytes_read=%s/%s elapsed=%.2fs",
                    self.dataset_id, file_rec.name, monitor.bytes_read, monitor.len,
                    time.perf_counter() - start,
                )
                raise
            logging.info(
                "Dataverse upload response: dataset_id=%s file=%s status=%s elapsed=%.2fs",
                self.dataset_id, file_rec.name, response.status_code, time.perf_counter() - start,
            )
            return response

    def __process_submit_dataset(self, dv_headers, str_dv_metadata, str_updated_metadata, target_repo_response, tdm):
        logging.info(f'Ingesting metadata {self.dataset_id} to {self.target.target_url}')
        dv_response = requests.post(self.target.target_url, headers=dv_headers, data=str_dv_metadata)
        # TODO: Check status code, then handle the case.  It must be 201
        logging.info(f"dv_response.status_code: {dv_response.status_code} dv_response.text: {dv_response.text}")
        identifier_items = []
        dv_response_json = dv_response.json()
        logging.info(f"Data ingest successfully! {json.dumps(dv_response_json)}")
        pid = dv_response_json["data"]["persistentId"]
        self.__set_repo_identifiers(identifier_items, pid, target_repo_response)
        tdm.external_identifiers = identifier_items#json.dumps([i.model_dump() for i in identifier_items])
        tdm.deposited_version = "DRAFT" # TODO: Check the version:https://guides.dataverse.org/en/latest/api/native-api.html#datasets
        tdm.deposit_status = DepositStatus.PROGRESS
        target_repo_response.content = dv_response_json
        target_repo_response.content_type = ResponseContentType.JSON
        target_repo_response.status_code = dv_response.status_code
        self.save_state(tdm)
        logging.info(
            "Dataverse dataset checkpoint saved before file uploads: dataset_id=%s pid=%s",
            self.dataset_id, pid,
        )
        if self.target.metadata and self.target.metadata.transformed_metadata and self.dataset_rec.metadata_type == MetadataType.JSON:
            self.__ingest_files(pid, str_updated_metadata, dv_headers)
            logging.info('The dataset and its file is successfully ingested.')

        if self.target.initial_release_version == StateVersion.PUBLISHED:
            logging.info('Publishing the dataset...')
            target_repo_response.status_code = self.__publish_dataset(pid, dv_headers)
            tdm.deposited_version = StateVersion.PUBLISHED

        tdm.deposit_status = DepositStatus.FINISH
        return dv_response, pid

    def __process_resubmit_dataset(self, dv_headers, str_dv_metadata, str_updated_metadata, tdm):
        target_repo_rec = self.db_manager.find_target_repo(dataset_id=self.dataset_id,
                                                           target_name=self.target.repo_name)
        #Update status to submit:
        self.db_manager.update_dataset_status(dataset_id=self.dataset_id, state=StateVersion.SUBMIT)
        pid = jmespath.search("[?protocol=='doi'].value | [0]", json.loads(target_repo_rec.external_identifiers))
        md_json = json.loads(str_dv_metadata)
        md_block_only = md_json["datasetVersion"]["metadataBlocks"]
        term_of_access = md_json["datasetVersion"]["termsOfAccess"]
        license_only = md_json["datasetVersion"]["license"]
        construct_new_dv = {"license": license_only, "termsOfAccess": term_of_access, "fileAccessRequest": True,
                            "metadataBlocks": md_block_only}
        str_updated_new_dv = json.dumps(construct_new_dv, indent=2)
        update_url = f'{self.target.base_url}/api/datasets/:persistentId/versions/:draft?persistentId={pid}'
        logging.info(f"Update {update_url} with dv_json: {str_updated_new_dv}")
        dv_response = requests.put(update_url, headers=dv_headers, data=str_updated_new_dv)
        # TODO: Check status code, then handle the case
        # This is Resubmit
        dv_response_json = dv_response.json()
        logging.info(f"Data Resubmit successfully! {json.dumps(dv_response_json)}")
        tdm.deposit_status = StateVersion.DRAFT
        tdm.deposit_status = DepositStatus.FINISH
        if self.target.metadata and self.target.metadata.transformed_metadata:
            self.__reingest_files(pid, str_updated_metadata, dv_headers)
        return dv_response, pid

    def __set_repo_identifiers(self, identifier_items, pid, target_repo):
        identifier_items.append(
            IdentifierItem(value=pid, url=f'{self.target.base_url}/dataset.xhtml?persistentId={pid}',
                           protocol=IdentifierProtocol('doi'), api_url=f'{self.target.base_url}/api/datasets/:persistentId?persistentId={pid}'))
        logging.info(f"pid: {pid}")
        target_repo.identifiers = identifier_items

    # When the transformation is done successfully, the transformed metadata is returned otherwise an error message is returned.
    def __transform_metadata_to_dataverse_json(self, str_updated_metadata_json, json_data_name: str, metadata_type: MetadataType = MetadataType.JSON) -> str:
        if self.target.metadata and self.target.metadata.transformed_metadata:
            transformer = [metadata for metadata in self.target.metadata.transformed_metadata if
                           metadata.name == json_data_name]
            if not transformer or len(transformer) != 1:
                logging.info("Error: Transformer not found or more than one transformer")
                #Skip transformation
                return str_updated_metadata_json
                # raise ValueError(f"Error: Transformer '{json_data_name}' not found or more than one transformer")
            if metadata_type == MetadataType.XML:
                str_dv_metadata = transform_xml(
                    transformer_url=f'{transformer[0].transformer_url}?app_name={self.app_name}',
                    str_tobe_transformed=str_updated_metadata_json
                )
            elif metadata_type == MetadataType.JSON:
                str_dv_metadata = transform(
                    transformer_url=f'{transformer[0].transformer_url}?app_name={self.app_name}',
                    str_tobe_transformed=str_updated_metadata_json
                )

                logging.info(f"TRANSFORMED str_dv_metadata: {str_updated_metadata_json}")

                str_dv_metadata = validate_json(str_dv_metadata)
                if not str_dv_metadata:
                    logging.info(f"Error: Not valid json: {str_dv_metadata}")
                    raise ValueError("Error: Not valid json")
            else:
                str_dv_metadata = str_updated_metadata_json
        else:
            str_dv_metadata = str_updated_metadata_json

        return str_dv_metadata

    def __create_generated_files(self, files_metadata) -> [DataFile]:
        generated_files = []
        merged_embargoes = {} 
        # Remove the existing generated files
        self.db_manager.delete_generated_files(self.dataset_id)
        # Snapshot the form's file list: the loop below reassigns files_metadata
        uploads = list(files_metadata)

        for tm in self.target.metadata.transformed_metadata:
            if tm.generate_file:
                gf_path = os.path.join(self.dataset_dir, tm.name)
                url = f'{tm.transformer_url}?app_name={self.app_name}' if tm.transformer_url else None
                is_pdf = tm.name.lower().endswith(".pdf")

                if url and is_pdf:
                    with open(gf_path, "wb") as f:
                        f.write(transform_to_bytes(url, self.dataset_rec.metadata_content))
                else:
                    content = transform(url, self.dataset_rec.metadata_content) if url else self.dataset_rec.metadata_content
                    with open(gf_path, "wt") as f:
                        f.write(content)

                gf_mimetype = mimetypes.guess_type(gf_path)[0]
                access_levels = AccessLevel.PRIVATE if tm.restricted else AccessLevel.PUBLIC
                generated_files.append(DataFile(
                    dataset_id=self.dataset_id, name=tm.name, path=gf_path,
                    size=os.path.getsize(gf_path), mime_type=gf_mimetype,
                    checksum=get_checksum(gf_path, algorithm="MD5"),
                    added_at=datetime.now(timezone.utc), access_level=access_levels,
                    state=DataFileState.GENERATED))

                if tm.merge_uploads and is_pdf:
                    generated_files.extend(self.__merge_uploads(tm, gf_path, uploads, merged_embargoes))

                name_to_remove = tm.name
                files_metadata = [file for file in files_metadata if file.get("name") != name_to_remove]

        return generated_files, files_metadata, merged_embargoes


    def __merge_uploads(self, tm, base_pdf_path, uploads, merged_embargoes) -> [DataFile]:
        """One merged PDF per upload flagged merge=true: generated pages first, then the upload."""
        merged = []
        for fm in uploads:
            if fm.get("merge") is not True:
                continue
            upload_name = fm.get("name", "")
            rec = self.db_manager.find_file_by_name(self.dataset_id, upload_name)
            if not upload_name.lower().endswith(".pdf") or not rec or rec.mime_type != "application/pdf":
                logging.warning(f'merge=true on "{upload_name}", but it is not an uploaded PDF. Skipping.')
                continue
            if not os.path.exists(rec.path):   # e.g. already ingested and deleted on an earlier submit
                logging.warning(f'Upload "{upload_name}" is no longer on disk. Skipping merge.')
                continue

            stem = f'{os.path.splitext(tm.name)[0]} - {os.path.splitext(upload_name)[0]}'
            name = re.sub(r'[\\/:*?"<>|;#]', '_', stem) + ".pdf"
            out_path = os.path.join(self.dataset_dir, name)
            try:
                writer = PdfWriter()
                writer.append(base_pdf_path)   # generated pages first
                writer.append(rec.path)        # then the upload
                with open(out_path, "wb") as f:
                    writer.write(f)
                writer.close()
            except Exception as e:             # corrupt or encrypted PDF
                logging.warning(f'Could not merge "{upload_name}": {e}. Skipping.')
                if os.path.exists(out_path):
                    os.remove(out_path)
                continue

            # The merged file contains the upload, so it must be at least as restricted as it
            restricted = bool(tm.restricted) or bool(fm.get("private"))
            if fm.get("embargo"):
                merged_embargoes[name] = fm["embargo"]
            merged.append(DataFile(
                dataset_id=self.dataset_id, name=name, path=out_path,
                size=os.path.getsize(out_path), mime_type="application/pdf",
                checksum=get_checksum(out_path, algorithm="MD5"),
                added_at=datetime.now(timezone.utc),
                access_level=AccessLevel.PRIVATE if restricted else AccessLevel.PUBLIC,
                state=DataFileState.GENERATED))
        return merged

    def __reingest_files(self, pid: str, str_updated_metadata_json: str, headers) -> int:
        logging.info(f'Ingesting files to {pid}')
        str_dv_file = self.__transform_metadata_to_dataverse_json(str_updated_metadata_json,
                                                                  app_settings.get("DV_FILES", "dataset-files.json"))
        dv_file_json = json.loads(str_dv_file)
        #Get the files metadata from the latest version:
        dv_latest_version = requests.get(f'{self.target.base_url}/api/datasets/:persistentId/versions/:latest?persistentId={pid}',
                                     headers=headers)
        #TODO: Check status code
        dv_latest_version_json = dv_latest_version.json()
        files_in_dv_target = dv_latest_version_json["data"]["files"]
        logging.info(f'Found {len(files_in_dv_target)} files in Remote Dataverse Target.')
        # Re-ingest generated files
        not_generated_file_in_dv_target = []
        for file in files_in_dv_target:
            jsonData = json.loads(str_dv_file).get(file["dataFile"]["filename"])
            if "__generated__files" in file.get("categories", []):
                dv_file_json[file["dataFile"]["filename"]]["processed"] = True
                file_id = file["dataFile"]["id"]
                file_rec = self.db_manager.find_file_by_name(self.dataset_id, file["dataFile"]["filename"])
                self.replace_file_dv_target(file, file_id, file_rec, headers, pid, jsonData)
            else:
                not_generated_file_in_dv_target.append(file)

        for file in not_generated_file_in_dv_target:
            jsonData = json.loads(str_dv_file).get(file["dataFile"]["filename"])
            file_id = file["dataFile"]["id"]
            # Check whether file is deleted in the database
            f_rec = self.db_manager.find_file_by_name(self.dataset_id, file["dataFile"]["filename"])
            if not f_rec:
                logging.info(f'File {file["dataFile"]["filename"]} is deleted in the database. So delete in Dataverse')
                delete_response = requests.delete(f'{self.target.base_url}/api/files/{file["dataFile"]["id"]}', headers=headers)
                logging.info(
                    f"delete_response.status_code: {delete_response.status_code} delete_response.text: {delete_response.text}")
            else:
                #update the dv_file_json
                dv_file_json[file["dataFile"]["filename"]]["processed"] = True
                logging.info(f'File {file["dataFile"]["filename"]} is not deleted in the database. So, check whether it is updated')
                # Check whether file is updated
                if f_rec.size != file["dataFile"]["filesize"] or f_rec.checksum != file["dataFile"]["checksum"]["value"]:
                    logging.info(f'File {file["dataFile"]["filename"]} is updated in the database. So re-ingest it')
                    # Re-ingest the file
                    self.replace_file_dv_target(file, file_id, file_rec, headers, pid, jsonData)
                else:
                    # Update only the file metadata
                    logging.warning(f'Dataverse bug? De Dataverse update metadata file is not working.'
                                    f' So, file {file["dataFile"]["filename"]} is not updated in the database.')

                    #TODO: CHECK UPDATE METADATA
                    # data = {"jsonData": json.dumps(jsonData)}
                    # url_base = f"{self.target.base_url}/api/files/{file_id}/metadata"
                    # headers["Content-Type"] = "application/json"
                    # print(headers)
                    # print(data)
                    # response_update_file = requests.post(url_base,  data=data, headers=headers)
                    # if response_update_file.status_code != status.HTTP_200_OK:
                    #     logging.error(f'File {file_rec.name} is FAIL metadata updated. Response: {response_update_file.reason}')
                    #     # raise ValueError(response_update_file.json())
                    # logging.info(f'File {file_rec.name} is successfully metadata updated')

        #now ingest new files
        #now ingest new files
        for file_element in dv_file_json:
            already_processed = dv_file_json[file_element].get("processed", False)
            if not already_processed:
                file_rec = self.db_manager.find_file_by_name(self.dataset_id, file_element)
                if file_rec:
                    logging.info(f'File {file_element} is not ingested. So ingest it')
                    jsonData = json.loads(str_dv_file).get(file_element)
                    mime = resolve_mime_type(file_rec.name, file_rec.mime_type)
                    jsonData["mimeType"] = mime
                    url_base = f"{self.target.base_url}/api/datasets/:persistentId/add?persistentId={pid}"
                    if file_rec.mime_type == "application/zip":
                        self.__handle_zip_file(file_rec, time.perf_counter())

                    response_ingest_file = self.__post_file(url_base, file_rec, mime, jsonData, headers)

                    if response_ingest_file.status_code != status.HTTP_200_OK:
                        detail = response_error_detail(response_ingest_file)
                        logging.error(f'File {file_rec.name} is FAIL ingested. Response: {detail}')
                        raise ValueError(detail)

                    response_data = response_ingest_file.json()
                    logging.info(f'File {file_rec.name} is successfully ingested. Response: {response_data}')
                    self.__add_file_embargo(headers, jsonData, pid, response_data)
                    self.__delete_file(file_rec)

    def replace_file_dv_target(self, file, file_id, file_rec, headers, pid, jsonData):
        start = time.perf_counter()
        mime = resolve_mime_type(file_rec.name, file_rec.mime_type)
        jsonData["forceReplace"] = True
        jsonData["mimeType"] = mime
        url_base = f"{self.target.base_url}/api/files/{file_id}/replace"
        timeout_seconds = app_settings.get("DATAVERSE_RESPONSE_TIMEOUT", 360000)

        logging.info(f'Start ingesting file {file_rec.name}. Size: {file_rec.size}. Ingest to {url_base}')
        response = self.__post_file(url_base, file_rec, mime, jsonData, headers)

        if response.status_code != status.HTTP_200_OK:
            logging.error(f'File {file_rec.name} failed to ingest. Response: {response.json()}')
            raise ValueError(response.json())

        logging.info(
            f'Finished ingesting file {file_rec.name} to {pid} in {round(time.perf_counter() - start, 2)} seconds.')
        self.__delete_file(file_rec)

    def __delete_file(self, file_rec):
        logging.debug(f'Deleting file: {file_rec.path}')

        if file_rec.state == DataFileState.GENERATED:
            os.remove(file_rec.path)
            logging.debug(f'Deleted GENERATED file: {file_rec.path}')
        else:
            tus_file_path = delete_symlink_and_target(file_rec.path)
            logging.debug(f'Actual file path: {tus_file_path}')
            if tus_file_path:
                self.__remove_tus_lock_file(file_rec.dataset_id, tus_file_path)

    def __remove_tus_lock_file(self, dataset_id, tus_file_path):
        tus_file_lock = tus_file_path.replace(f'-{dataset_id}.{self.app_name}', '.lock')
        logging.debug(f'Lock file: {tus_file_lock}')
        if os.path.exists(tus_file_lock):
            os.remove(tus_file_lock)
            logging.debug(f'Deleted lock file: {tus_file_lock}')
        else:
            logging.warning(f'Lock file not found: {tus_file_lock}')

    def __ingest_files(self, pid: str, str_updated_metadata_json: str, headers) -> int:
        logging.info(f'Ingesting files to {pid}')
        str_dv_file = self.__transform_metadata_to_dataverse_json(str_updated_metadata_json, app_settings.get("DV_FILES", "dataset-files.json"))

        for file_rec in self.db_manager.find_non_registered_files(dataset_id=self.dataset_id):
            logging.info(f'Ingesting file {file_rec.name}. Size: {file_rec.size} Path: {file_rec.path}')
            jsonData = json.loads(str_dv_file).get(file_rec.name)
            if not jsonData:
                continue

            mime = resolve_mime_type(file_rec.name, file_rec.mime_type)
            jsonData["mimeType"] = mime
            logging.info(f'{file_rec.name} -> {mime}')

            start_timer = time.perf_counter()
            if file_rec.mime_type == "application/zip":
                self.__handle_zip_file(file_rec, start_timer)

            url_base = f"{self.target.base_url}/api/datasets/:persistentId/add?persistentId={pid}"
            logging.info(f'Start ingesting file {file_rec.name}. Size: {file_rec.size}. Ingest to {url_base}')
            file_rec.ingest_status = IngestFileStatus.IN_PROGRESS
            file_rec.ingested_at = datetime.now(timezone.utc)
            self.db_manager.update_file(file_rec)

            response = self.__post_file(url_base, file_rec, mime, jsonData, headers)

            if response.status_code != status.HTTP_200_OK:
                detail = response_error_detail(response)
                logging.error(f'File {file_rec.name} failed to ingest. Response: {detail}')
                file_rec.ingest_status = IngestFileStatus.FAILED
                file_rec.ingest_status_message = f'File {file_rec.name} - {detail}'
                self.db_manager.update_file(file_rec)
                raise ValueError(detail)

            response_data = response.json()
            msg = f'File {file_rec.name} is successfully ingested - streamed using python'
            logging.info(msg)

            file_rec.ingest_status = IngestFileStatus.SUCCESS
            file_rec.ingest_status_message = msg
            file_rec.ingest_duration = round(time.perf_counter() - start_timer, 2)
            self.db_manager.update_file(file_rec)
            logging.info(f'Finish ingesting file {file_rec.name} to {pid} in {file_rec.ingest_duration} seconds.')
            self.__delete_file(file_rec)
            self.__add_file_embargo(headers, jsonData, pid, response_data)

    def __handle_zip_file(self, file, start):
        tus_real_file_path = os.readlink(file.path)
        zip_file_name = f'{os.path.dirname(tus_real_file_path)}/{file.name}'
        os.remove(file.path)
        os.rename(tus_real_file_path, zip_file_name)
        logging.info(f'Start zipping file {file.name}. Real path: {zip_file_name}')
        zip_a_zipfile_with_progress(zip_file_name, file.path)
        os.remove(zip_file_name)
        logging.info(
            f'Finished zipping file {file.name} of {tus_real_file_path} in {round(time.perf_counter() - start, 2)} seconds')
        self.__remove_tus_lock_file(file.dataset_id, tus_real_file_path)

    def __add_file_embargo(self, headers, jsonData, pid, response_data):
        if 'embargo' in jsonData:
            file_id = response_data['data']['files'][0]['dataFile']['id']
            json_data = {'dateAvailable': jsonData['embargo'], 'reason': '', 'fileIds': [file_id]}
            response = requests.post(
                f"{self.target.base_url}/api/datasets/:persistentId/files/actions/:set-embargo?persistentId={pid}",
                headers=headers,
                json=json_data
            )
            if response.status_code != status.HTTP_200_OK:
                raise ValueError(response.text)

    def __publish_dataset(self, pid, headers) -> int:
        return requests.post(
            f"{self.target.base_url}/api/datasets/:persistentId/actions/:publish?persistentId={pid}&type=major",
            headers=headers,
        ).status_code
