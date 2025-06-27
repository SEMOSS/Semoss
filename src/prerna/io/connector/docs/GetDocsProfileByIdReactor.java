package prerna.io.connector.docs;

import java.sql.ResultSet;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;

import prerna.engine.api.IDatabaseEngine;
import prerna.reactor.AbstractReactor;
import prerna.sablecc2.om.PixelDataType;
import prerna.sablecc2.om.PixelOperationType;
import prerna.sablecc2.om.ReactorKeysEnum;
import prerna.sablecc2.om.nounmeta.NounMetadata;
import prerna.util.Utility;

public class GetDocsProfileByIdReactor extends AbstractReactor {
	
	private static final String EngineId = "26a0d483-a005-4885-8420-46c685c5ee52";

	public GetDocsProfileByIdReactor() {
		this.keysToGet = new String[] { ReactorKeysEnum.ID.getKey() };
		this.keyRequired = new int[] { 1 };
	}

	@Override
	public NounMetadata execute() {
		this.organizeKeys();
		String id = this.keyValue.get(this.keysToGet[0]);
		String tableName = null;
		String ID = "id";
		String DOCID = "docid";
		String ResultSetObj = "RESULTSET_OBJECT";
		List<String> docProfile = new ArrayList<>();
		try {
			IDatabaseEngine database = Utility.getDatabase(EngineId);
			List<String> tableNames = database.getPixelConcepts();
			for (String table : tableNames) {
				tableName = table;
			}
			String query = " select docid,name,docname,datecreated,lastupdateddate,servicejson,insight_usermailid,insight_username from "
					+ tableName + " where id= " + id;
			@SuppressWarnings("unchecked")
			HashMap<String, String> hashmap = (HashMap<String, String>) database.execQuery(query);
			Object rsObj = hashmap.get(ResultSetObj);

			if (rsObj instanceof ResultSet) {
				ResultSet rs = (ResultSet) rsObj;
				while (rs.next()) {
					docProfile.add(rs.getString("docid"));
					docProfile.add(rs.getString("name"));
					docProfile.add(rs.getString("docname"));
					docProfile.add(rs.getString("datecreated"));
					docProfile.add(rs.getString("lastupdateddate"));
					docProfile.add(rs.getString("servicejson"));
				}
			}
			HashMap<String, Object> res = new HashMap<>();
			res.put(ID, id);
			res.put(DOCID, docProfile);
			return new NounMetadata(res, PixelDataType.CUSTOM_DATA_STRUCTURE, PixelOperationType.OPERATION);

		} catch (Exception e) {
			e.printStackTrace();
			String error = "Error in getting the user details";
			return new NounMetadata(error + ":" + e.getMessage(), PixelDataType.CUSTOM_DATA_STRUCTURE,
					PixelOperationType.OPERATION);
		}

	}

	@Override
	public String getReactorDescription() {
		return "This reactor returns the details of the document.";
	}

	@Override
	protected String getDescriptionForKey(String key) {
		if (key.equals(ReactorKeysEnum.ID.getKey())) {
			return "Id" + ReactorKeysEnum.ID.getKey();
		}
		return super.getDescriptionForKey(key);
	}

}
