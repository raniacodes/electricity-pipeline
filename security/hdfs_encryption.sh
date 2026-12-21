# HDFS encryption zone for the house info file.
# Meant to be run one block at a time as hadoopuser on the name node.

# ---- 1. Create the user ----
sudo adduser houseadmin

# ---- 2. Start the Key Management Server (KMS) on data node 1 ----
# (core-site.xml must have hadoop.security.key.provider.path = kms://http@hd-data1:9600/kms)
ssh hadoopuser@hd-data1
hadoop --daemon start kms
jps                      # should show KMSWebServer
exit

# ---- 3. Create the encryption key and the encryption zone ----
hadoop key create housekey
hadoop fs -mkdir -p /secure/houseinfo
hdfs crypto -createZone -keyName housekey -path /secure/houseinfo
hdfs crypto -listZones

# ---- 4. Make houseadmin the only user with access ----
hadoop fs -chown -R houseadmin:houseadmin /secure/houseinfo
hadoop fs -chmod -R 700 /secure/houseinfo
hadoop fs -ls /secure

# ---- 5. houseadmin uploads House_Info.csv (it is encrypted on write) ----
cp /home/hadoopuser/hive_upload/houseinfo/House_Info.csv /tmp/House_Info.csv
chmod 644 /tmp/House_Info.csv
su houseadmin
cd /opt/hadoop/bin
./hadoop fs -copyFromLocal /tmp/House_Info.csv /secure/houseinfo/
./hadoop fs -cat /secure/houseinfo/House_Info.csv | head -5      # works: decrypted for houseadmin
exit
rm /tmp/House_Info.csv

# ---- 6. Remove the old unencrypted copies (HDFS and local) ----
hadoop fs -rm -r /user/hadoopuser/electricity_project/houseinfo
rm -r /home/hadoopuser/hive_upload/houseinfo

# ---- 7. Prove the file is encrypted ----
hdfs crypto -getFileEncryptionInfo -path /secure/houseinfo/House_Info.csv

# ---- 8. Prove other users cannot read it ----
sudo adduser testuser5
su testuser5
cd /opt/hadoop/bin
./hadoop fs -cat /secure/houseinfo/House_Info.csv    # Permission denied
exit

# ---- 9. Block the HDFS superuser (hadoopuser) from decrypting ----
# hadoopuser started the name node, so HDFS skips permission checks for it.
# The KMS key ACL decides who may decrypt files in the zone.
# On data node 1 add to /opt/hadoop/etc/hadoop/kms-acls.xml:
#   <property>
#     <name>key.acl.housekey.DECRYPT_EEK</name>
#     <value>houseadmin</value>
#   </property>
# (KMS reloads this file automatically.) Then, as hadoopuser:
hadoop fs -cat /secure/houseinfo/House_Info.csv      # refused by KMS: not allowed to decrypt
